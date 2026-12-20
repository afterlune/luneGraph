package filestore_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/checkpoint/storetest"
	"github.com/afterlune/luneGraph/internal/filestore"
)

func TestStoreContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) graph.Store[storetest.State] {
		path := filepath.Join(t.TempDir(), "runs.store")
		store, err := filestore.Open(context.Background(), path, checkpoint.JSON[storetest.State]{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	})
}

func TestOpenReopenAndEdgeCases(t *testing.T) {
	ctx := context.Background()
	var typedNil *checkpoint.JSON[int]
	if _, err := filestore.Open[int](nil, "a.store", checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted nil context")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := filestore.Open[int](canceled, filepath.Join(t.TempDir(), "a.store"), checkpoint.JSON[int]{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Open = %v", err)
	}
	if _, err := filestore.Open[int](ctx, "a.store", nil); err == nil {
		t.Fatal("accepted nil codec")
	}
	if _, err := filestore.Open[int](ctx, "a.store", typedNil); err == nil {
		t.Fatal("accepted typed-nil codec")
	}
	for _, bad := range []string{"", "  ", ":memory:", "file:runs.store"} {
		if _, err := filestore.Open[int](ctx, bad, checkpoint.JSON[int]{}); err == nil {
			t.Fatalf("accepted invalid path %q", bad)
		}
	}
	if _, err := filestore.Open[int](ctx, filepath.Join(t.TempDir(), "missing", "runs.store"), checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted missing parent")
	}
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := filestore.Open[int](ctx, filepath.Join(notDir, "runs.store"), checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted non-directory parent")
	}

	corruptPath := filepath.Join(t.TempDir(), "corrupt.store")
	if err := os.WriteFile(corruptPath, []byte("{bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := filestore.Open[int](ctx, corruptPath, checkpoint.JSON[int]{}); !errors.Is(err, checkpoint.ErrCorrupt) {
		t.Fatalf("corrupt Open = %v", err)
	}

	var nilStore *filestore.Store[int]
	if err := nilStore.Close(); err != nil {
		t.Fatalf("nil Close = %v", err)
	}
	cp := graph.Checkpoint[int]{FormatVersion: graph.CheckpointFormatVersion, RunID: "run", DefinitionID: "def", Revision: 1}
	if err := nilStore.Create(ctx, cp); err == nil {
		t.Fatal("nil Create succeeded")
	}
	if _, err := nilStore.Load(ctx, "run"); err == nil {
		t.Fatal("nil Load succeeded")
	}
	if _, err := nilStore.LoadHeader(ctx, "run"); err == nil {
		t.Fatal("nil LoadHeader succeeded")
	}
	if err := nilStore.Commit(ctx, 1, cp.Change()); err == nil {
		t.Fatal("nil Commit succeeded")
	}
	if err := nilStore.Delete(ctx, "run"); err == nil {
		t.Fatal("nil Delete succeeded")
	}

	path := filepath.Join(t.TempDir(), "reopen.store")
	store, err := filestore.Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	cp.Invocations = []graph.Invocation[int]{{ID: "i1", CallID: "c1", Node: "start", Status: graph.InvocationReady, State: 42}}
	if err := store.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, ""); err == nil {
		t.Fatal("Delete accepted empty ID")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Create(ctx, cp); err == nil {
		t.Fatal("closed Create succeeded")
	}
	reopened, err := filestore.Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Load(ctx, "run")
	if err != nil || len(got.Invocations) != 1 || got.Invocations[0].State != 42 {
		t.Fatalf("reopened Load = %+v, %v", got, err)
	}
	bad := cp
	bad.Revision = 2
	if err := reopened.Create(ctx, bad); !errors.Is(err, graph.ErrInvalidCheckpoint) {
		t.Fatalf("Create revision 2 = %v", err)
	}
	if _, err := reopened.LoadHeader(ctx, "missing"); !errors.Is(err, checkpoint.ErrNotFound) {
		t.Fatalf("missing LoadHeader = %v", err)
	}

	// Open on an existing directory covers non-ErrNotExist read error.
	if _, err := filestore.Open[int](ctx, t.TempDir(), checkpoint.JSON[int]{}); err == nil {
		t.Fatal("accepted directory as store path")
	}

	// Codec failure paths for Create, Commit, and Load (Final and Invocation).
	codecErr := errors.New("codec boom")
	badCodecPath := filepath.Join(t.TempDir(), "codec.store")
	badStore, err := filestore.Open(ctx, badCodecPath, failingCodec{failAppend: true, err: codecErr})
	if err != nil {
		t.Fatal(err)
	}
	defer badStore.Close()
	if err := badStore.Create(ctx, cp); !errors.Is(err, codecErr) {
		t.Fatalf("Create invocation encode err = %v", err)
	}
	final := 7
	termCP := graph.Checkpoint[int]{FormatVersion: graph.CheckpointFormatVersion, RunID: "term", DefinitionID: "def", Revision: 1, Completed: true, Final: &final}
	if err := badStore.Create(ctx, termCP); !errors.Is(err, codecErr) {
		t.Fatalf("Create final encode err = %v", err)
	}
	okStore, err := filestore.Open(ctx, badCodecPath, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	defer okStore.Close()
	if err := okStore.Create(ctx, cp); err != nil {
		t.Fatal(err)
	}
	if err := okStore.Create(ctx, termCP); err != nil {
		t.Fatal(err)
	}
	badCommit := cp
	badCommit.Revision = 2
	if err := badStore.Commit(ctx, 1, badCommit.Change()); !errors.Is(err, codecErr) {
		t.Fatalf("Commit encode err = %v", err)
	}
	// Mismatched DefinitionID / missing run / stale revision on Commit.
	mismatch := badCommit
	mismatch.DefinitionID = "other"
	if err := okStore.Commit(ctx, 1, mismatch.Change()); !errors.Is(err, graph.ErrConflict) {
		t.Fatalf("Commit DefinitionID mismatch = %v", err)
	}
	missing := badCommit
	missing.RunID = "missing"
	if err := okStore.Commit(ctx, 1, missing.Change()); !errors.Is(err, graph.ErrConflict) {
		t.Fatalf("Commit missing run = %v", err)
	}
	if err := okStore.Commit(ctx, 9, badCommit.Change()); !errors.Is(err, graph.ErrConflict) {
		t.Fatalf("Commit stale revision = %v", err)
	}
	badDecode, err := filestore.Open(ctx, badCodecPath, failingCodec{failUnmarshal: true, err: codecErr})
	if err != nil {
		t.Fatal(err)
	}
	defer badDecode.Close()
	if _, err := badDecode.Load(ctx, "run"); !errors.Is(err, codecErr) {
		t.Fatalf("Load invocation decode err = %v", err)
	}
	if _, err := badDecode.Load(ctx, "term"); !errors.Is(err, codecErr) {
		t.Fatalf("Load final decode err = %v", err)
	}
}

func TestStorePathAliasesShareLockAndCache(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	basePath := filepath.Join(dir, "runs.json")

	makeCP := func(runID string) graph.Checkpoint[int] {
		return graph.Checkpoint[int]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         runID,
			DefinitionID:  "alias-v1",
			Revision:      1,
			NextID:        3,
			Invocations:   []graph.Invocation[int]{{ID: "i1", CallID: "c2", Node: "n", State: 1, Status: graph.InvocationReady}},
		}
	}

	assertShared := func(t *testing.T, pathA, pathB string) {
		t.Helper()
		a, err := filestore.Open(ctx, pathA, checkpoint.JSON[int]{})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		b, err := filestore.Open(ctx, pathB, checkpoint.JSON[int]{})
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		if err := a.Create(ctx, makeCP("run-a")); err != nil {
			t.Fatalf("create run-a: %v", err)
		}
		if err := b.Create(ctx, makeCP("run-b")); err != nil {
			t.Fatalf("create run-b: %v", err)
		}
		if _, err := a.Load(ctx, "run-b"); err != nil {
			t.Fatalf("handle A missing run-b: %v", err)
		}
		if _, err := b.Load(ctx, "run-a"); err != nil {
			t.Fatalf("handle B missing run-a: %v", err)
		}
		reopened, err := filestore.Open(ctx, pathA, checkpoint.JSON[int]{})
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		if _, err := reopened.Load(ctx, "run-a"); err != nil {
			t.Fatalf("reopened missing run-a: %v", err)
		}
		if _, err := reopened.Load(ctx, "run-b"); err != nil {
			t.Fatalf("reopened missing run-b: %v", err)
		}
	}

	if runtime.GOOS == "windows" {
		t.Run("windows_case_alias", func(t *testing.T) {
			assertShared(t, basePath, filepath.Join(dir, strings.ToUpper("runs.json")))
		})
	}

	t.Run("symlink_alias", func(t *testing.T) {
		linkDir := t.TempDir()
		realPath := filepath.Join(linkDir, "real.json")
		linkPath := filepath.Join(linkDir, "link.json")
		if err := os.Symlink(realPath, linkPath); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
		assertShared(t, realPath, linkPath)
	})
}

type failingCodec struct {
	failAppend    bool
	failUnmarshal bool
	err           error
}

func (c failingCodec) Append(dst []byte, v int) ([]byte, error) {
	if c.failAppend {
		return dst, c.err
	}
	return checkpoint.JSON[int]{}.Append(dst, v)
}

func (c failingCodec) Unmarshal(data []byte) (int, error) {
	if c.failUnmarshal {
		return 0, c.err
	}
	return checkpoint.JSON[int]{}.Unmarshal(data)
}
