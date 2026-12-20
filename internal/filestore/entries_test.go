package filestore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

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
