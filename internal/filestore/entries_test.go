package filestore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
)

func TestPathEntryRefCountAndEvictionOnClose(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "cache.json")

	a, err := Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := canonicalStorePath(path)
	if err != nil {
		t.Fatal(err)
	}

	entriesMu.Lock()
	e := entries[key]
	refs := e.refs
	entriesMu.Unlock()
	if e == nil || refs != 2 {
		t.Fatalf("after 2 opens: entry=%v refs=%d, want 2", e, refs)
	}

	if err := a.Create(ctx, graph.Checkpoint[int]{
		FormatVersion: graph.CheckpointFormatVersion,
		RunID:         "secret-run",
		DefinitionID:  "def",
		Revision:      1,
		NextID:        3,
		Invocations:   []graph.Invocation[int]{{ID: "i1", CallID: "c2", Node: "n", State: 42, Status: graph.InvocationReady}},
	}); err != nil {
		t.Fatal(err)
	}

	// Closing handle a twice must decrement refs only once.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	entriesMu.Lock()
	refs = entries[key].refs
	entriesMu.Unlock()
	if refs != 1 {
		t.Fatalf("after closing a twice: refs=%d, want 1", refs)
	}

	// Closing the last handle must evict the entry and clear cached data.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	entriesMu.Lock()
	_, stillPresent := entries[key]
	entriesMu.Unlock()
	if stillPresent {
		t.Fatalf("entry %q still retained in global cache after all handles closed", key)
	}
	if len(e.data.Runs) != 0 {
		t.Fatalf("cached runs were not cleared on final close: %+v", e.data.Runs)
	}

	// A failed Open must not leak a pathEntry.
	corruptPath := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(corruptPath, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, corruptPath, checkpoint.JSON[int]{}); err == nil {
		t.Fatal("expected error opening corrupt file")
	}
	_, corruptKey, err := canonicalStorePath(corruptPath)
	if err != nil {
		t.Fatal(err)
	}
	entriesMu.Lock()
	_, leaked := entries[corruptKey]
	entriesMu.Unlock()
	if leaked {
		t.Fatalf("failed Open leaked entry %q", corruptKey)
	}
}

type blockingCodec struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *blockingCodec) Append(dst []byte, v int) ([]byte, error) {
	c.once.Do(func() { close(c.entered) })
	<-c.release
	return checkpoint.JSON[int]{}.Append(dst, v)
}

func (c *blockingCodec) Unmarshal(data []byte) (int, error) {
	return checkpoint.JSON[int]{}.Unmarshal(data)
}

func TestCloseWaitsForInFlightCodecAndSharesEntryOnReopen(t *testing.T) {
	ctx := context.Background()
	makeCP := func(runID string, rev uint64) graph.Checkpoint[int] {
		return graph.Checkpoint[int]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         runID,
			DefinitionID:  "def",
			Revision:      rev,
			NextID:        3,
			Invocations:   []graph.Invocation[int]{{ID: "i1", CallID: "c2", Node: "n", State: 1, Status: graph.InvocationReady}},
		}
	}

	t.Run("create_blocked_in_codec", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "reopen.json")
		_, key, err := canonicalStorePath(path)
		if err != nil {
			t.Fatal(err)
		}
		codec := &blockingCodec{entered: make(chan struct{}), release: make(chan struct{})}
		a, err := Open(ctx, path, codec)
		if err != nil {
			t.Fatal(err)
		}

		createDone := make(chan error, 1)
		go func() {
			createDone <- a.Create(ctx, makeCP("run-a", 1))
		}()
		<-codec.entered

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- a.Close()
		}()

		// Wait until a.Close marks the handle closed before reopening b.
		deadline := time.Now().Add(2 * time.Second)
		for !a.isClosed() {
			if time.Now().After(deadline) {
				close(codec.release)
				t.Fatal("Close did not mark handle closed")
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case err := <-closeDone:
			close(codec.release)
			t.Fatalf("Close returned before in-flight Create finished: %v", err)
		default:
		}

		// Entry must remain alive and shared when handle b reopens the same path.
		entriesMu.Lock()
		entryA := entries[key]
		entriesMu.Unlock()
		if entryA == nil || entryA.refs != 1 {
			close(codec.release)
			t.Fatalf("entry must stay referenced while Create is in flight: %+v", entryA)
		}

		b, err := Open(ctx, path, checkpoint.JSON[int]{})
		if err != nil {
			close(codec.release)
			t.Fatal(err)
		}
		entriesMu.Lock()
		entryB := entries[key]
		entriesMu.Unlock()
		if entryB != entryA || entryB.refs != 2 {
			close(codec.release)
			b.Close()
			t.Fatalf("reopened handle did not share pathEntry: entryA=%p entryB=%p refs=%d", entryA, entryB, entryB.refs)
		}

		if err := b.Create(ctx, makeCP("run-b", 1)); err != nil {
			close(codec.release)
			b.Close()
			t.Fatalf("b.Create failed: %v", err)
		}

		// Unblock a's Codec: a.Create must see closed and not mutate entry or disk.
		close(codec.release)
		if err := <-createDone; err == nil || !strings.Contains(err.Error(), "closed") {
			b.Close()
			t.Fatalf("a.Create = %v, want closed error", err)
		}
		if err := <-closeDone; err != nil {
			b.Close()
			t.Fatalf("a.Close = %v", err)
		}
		if _, err := b.Load(ctx, "run-b"); err != nil {
			b.Close()
			t.Fatalf("b.Load(run-b) = %v", err)
		}
		if _, err := b.Load(ctx, "run-a"); !errors.Is(err, checkpoint.ErrNotFound) {
			b.Close()
			t.Fatalf("b.Load(run-a) = %v, want ErrNotFound", err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		entriesMu.Lock()
		_, present := entries[key]
		entriesMu.Unlock()
		if present {
			t.Fatalf("entry %q still present after both handles closed", key)
		}
	})

	t.Run("commit_blocked_in_codec", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "commit.json")
		_, key, err := canonicalStorePath(path)
		if err != nil {
			t.Fatal(err)
		}
		seed, err := Open(ctx, path, checkpoint.JSON[int]{})
		if err != nil {
			t.Fatal(err)
		}
		if err := seed.Create(ctx, makeCP("run-c", 1)); err != nil {
			seed.Close()
			t.Fatal(err)
		}
		if err := seed.Close(); err != nil {
			t.Fatal(err)
		}

		codec := &blockingCodec{entered: make(chan struct{}), release: make(chan struct{})}
		a, err := Open(ctx, path, codec)
		if err != nil {
			t.Fatal(err)
		}
		commitDone := make(chan error, 1)
		go func() {
			commitDone <- a.Commit(ctx, 1, makeCP("run-c", 2).Change())
		}()
		<-codec.entered

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- a.Close()
		}()
		deadline := time.Now().Add(2 * time.Second)
		for !a.isClosed() {
			if time.Now().After(deadline) {
				close(codec.release)
				t.Fatal("Close did not mark handle closed")
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case err := <-closeDone:
			close(codec.release)
			t.Fatalf("Close returned before in-flight Commit finished: %v", err)
		default:
		}
		close(codec.release)
		if err := <-commitDone; err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("a.Commit = %v, want closed error", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("a.Close = %v", err)
		}
		entriesMu.Lock()
		_, present := entries[key]
		entriesMu.Unlock()
		if present {
			t.Fatalf("entry %q still present after commit handle closed", key)
		}

		reopened, err := Open(ctx, path, checkpoint.JSON[int]{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		header, err := reopened.LoadHeader(ctx, "run-c")
		if err != nil || header.Revision != 1 {
			t.Fatalf("reopened header = %+v, %v; want Revision=1", header, err)
		}
	})
}
