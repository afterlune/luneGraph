package ledger

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func openTest(t *testing.T, path string) *Ledger {
	t.Helper()
	l, err := Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	})
	return l
}

func TestReplayAndIsolation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "effects.json")
	l := openTest(t, path)
	ctx := context.Background()
	key := Key{"v1", "run", "call"}
	for _, request := range []struct {
		key         Key
		delta, want int64
	}{
		{key, 3, 3}, {Key{"v1", "other", "call"}, 4, 7}, {key, 3, 3},
		{Key{"v2", "run", "call"}, 2, 2}, {Key{"v1", "run", "next"}, -1, 6},
	} {
		got, err := l.Add(ctx, request.key, request.delta)
		if err != nil || got != request.want {
			t.Fatalf("Add(%+v) = %d, %v; want %d", request, got, err, request.want)
		}
	}
	if _, err := l.Add(ctx, key, 8); !errors.Is(err, ErrRequestMismatch) {
		t.Fatalf("mismatched replay: %v", err)
	}
	value, receipts, err := l.Inspect(ctx, "v1")
	if err != nil || value != 6 || receipts != 3 {
		t.Fatalf("value=%d receipts=%d err=%v", value, receipts, err)
	}
	reopened := openTest(t, path)
	value, receipts, err = reopened.Inspect(ctx, "v1")
	if err != nil || value != 6 || receipts != 3 {
		t.Fatalf("reopened value=%d receipts=%d err=%v", value, receipts, err)
	}
}

func TestOpenRejectsInvalidPathsAndInitializationFailures(t *testing.T) {
	ctx := context.Background()
	if _, err := Open(nil, "effects.json"); err == nil {
		t.Fatal("Open accepted nil context")
	}
	for _, path := range []string{"", "  ", ":memory:", "file:effects.json"} {
		if _, err := Open(ctx, path); err == nil {
			t.Errorf("Open accepted path %q", path)
		}
	}
	missingParent := filepath.Join(t.TempDir(), "missing", "effects.json")
	if _, err := Open(ctx, missingParent); err == nil {
		t.Fatal("Open accepted a path with a missing parent directory")
	}
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, filepath.Join(notDir, "effects.json")); err == nil {
		t.Fatal("Open accepted a non-directory parent")
	}
	corrupt := filepath.Join(t.TempDir(), "corrupt.json")
	if err := os.WriteFile(corrupt, []byte("{bad"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, corrupt); err == nil {
		t.Fatal("Open accepted corrupt ledger file")
	}
	if _, err := Open(ctx, t.TempDir()); err == nil {
		t.Fatal("Open accepted directory path")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := Open(canceled, filepath.Join(t.TempDir(), "canceled.json")); !errors.Is(err, context.Canceled) {
		t.Fatalf("Open with canceled context = %v", err)
	}
}

func TestAddRejectsIncompleteReceiptKeys(t *testing.T) {
	l := openTest(t, filepath.Join(t.TempDir(), "effects.json"))
	if _, err := l.Add(nil, Key{"v1", "run", "call"}, 1); err == nil {
		t.Fatal("Add accepted nil context")
	}
	for _, key := range []Key{
		{},
		{RunID: "run", CallID: "call"},
		{Namespace: "v1", CallID: "call"},
		{Namespace: "v1", RunID: "run"},
	} {
		if _, err := l.Add(context.Background(), key, 1); err == nil {
			t.Errorf("Add accepted incomplete key %+v", key)
		}
	}
}

func TestConcurrentDuplicateAcrossHandles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "effects.json")
	ledgers := []*Ledger{openTest(t, path), openTest(t, path)}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			got, err := ledgers[i%2].Add(context.Background(), Key{"v1", "run", "call"}, 7)
			if err != nil || got != 7 {
				t.Errorf("concurrent Add = %d, %v", got, err)
			}
		})
	}
	wg.Wait()
	value, receipts, err := ledgers[0].Inspect(context.Background(), "v1")
	if err != nil || value != 7 || receipts != 1 {
		t.Fatalf("value=%d receipts=%d err=%v", value, receipts, err)
	}
}

func TestWriteFailureRollsBackCounterAndReceipt(t *testing.T) {
	l := openTest(t, filepath.Join(t.TempDir(), "effects.json"))
	ctx := context.Background()
	if _, err := l.Add(ctx, Key{"v1", "run", "first"}, 2); err != nil {
		t.Fatal(err)
	}
	writeErr := errors.New("write failure")
	l.beforeWrite = func() error { return writeErr }
	key := Key{"v1", "run", "second"}
	if _, err := l.Add(ctx, key, 5); !errors.Is(err, writeErr) {
		t.Fatalf("write failure = %v, want %v", err, writeErr)
	}
	value, receipts, err := l.Inspect(ctx, "v1")
	if err != nil || value != 2 || receipts != 1 {
		t.Fatalf("partial write: value=%d receipts=%d err=%v", value, receipts, err)
	}
	l.beforeWrite = nil
	if got, err := l.Add(ctx, key, 5); err != nil || got != 7 {
		t.Fatalf("retry = %d, %v", got, err)
	}
}

func TestOverflowAndCanceledRequest(t *testing.T) {
	l := openTest(t, filepath.Join(t.TempDir(), "effects.json"))
	ctx := context.Background()
	if _, err := l.Add(ctx, Key{"v1", "run", "first"}, math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Add(ctx, Key{"v1", "run", "overflow"}, 1); err == nil {
		t.Fatal("overflow accepted")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := l.Add(canceled, Key{"v1", "run", "canceled"}, -1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Add: %v", err)
	}
	if _, _, err := l.Inspect(canceled, "v1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Inspect: %v", err)
	}
	if _, _, err := l.Inspect(nil, "v1"); err == nil {
		t.Fatal("Inspect accepted nil context")
	}
	_, receipts, err := l.Inspect(ctx, "v1")
	if err != nil || receipts != 1 {
		t.Fatalf("receipts=%d, %v", receipts, err)
	}
}
