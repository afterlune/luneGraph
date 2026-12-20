package graph_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
)

func TestConfigMigrateUpgradesCheckpoints(t *testing.T) {
	migrate := func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], error) {
		if cp.FormatVersion == 9 {
			cp.FormatVersion = graph.CheckpointFormatVersion
			for i := range cp.Invocations {
				if cp.Invocations[i].Node == "legacy" {
					cp.Invocations[i].Node = "work"
					cp.Invocations[i].State += 10
				}
			}
		}
		return cp, nil
	}

	build := func(m func(graph.Checkpoint[int]) (graph.Checkpoint[int], error)) *graph.Runner[int] {
		g := graph.New[int]("work")
		node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s + 1), nil
		})
		r, err := g.Compile(graph.Config[int]{
			DefinitionID: "migrate-v1",
			Clone:        graph.ValueClone[int],
			Migrate:      m,
		})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	oldCP := func(runID string) graph.Checkpoint[int] {
		return graph.Checkpoint[int]{
			FormatVersion: 9,
			RunID:         runID,
			DefinitionID:  "migrate-v1",
			Revision:      1,
			NextID:        3,
			Invocations: []graph.Invocation[int]{
				{ID: "i1", CallID: "c2", Node: "legacy", State: 5, Status: graph.InvocationReady},
			},
		}
	}

	ctx := context.Background()
	r := build(migrate)

	t.Run("recover", func(t *testing.T) {
		base := newMemoryStore(t)
		cp := oldCP("mig-recover")
		// Seed a FormatVersion 10 shell in memory, then return the legacy v9 snapshot from Load.
		seed := cp
		seed.FormatVersion = graph.CheckpointFormatVersion
		if err := base.Create(ctx, seed); err != nil {
			t.Fatal(err)
		}
		store := &legacyLoadStore{Store: base, override: cp}
		_, res, err := r.Recover(ctx, "mig-recover", nil, store, graph.Options{})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 16 {
			t.Fatalf("recover migrated = %+v, %v", res, err)
		}
	})

	t.Run("resume_in_memory", func(t *testing.T) {
		_, res, err := r.Resume(ctx, oldCP("mig-resume-mem"), nil, nil, graph.Options{})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 16 {
			t.Fatalf("resume in-memory migrated = %+v, %v", res, err)
		}
	})

	t.Run("resume_with_store", func(t *testing.T) {
		base := newMemoryStore(t)
		cp := oldCP("mig-resume-store")
		seed := cp
		seed.FormatVersion = graph.CheckpointFormatVersion
		if err := base.Create(ctx, seed); err != nil {
			t.Fatal(err)
		}
		store := &legacyLoadStore{Store: base, override: cp}
		_, res, err := r.Resume(ctx, cp, nil, store, graph.Options{})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 16 {
			t.Fatalf("resume store migrated = %+v, %v", res, err)
		}
	})

	t.Run("fork", func(t *testing.T) {
		store := newMemoryStore(t)
		forked, err := r.Fork(ctx, "mig-forked", oldCP("mig-src"), store)
		if err != nil {
			t.Fatal(err)
		}
		if forked.FormatVersion != graph.CheckpointFormatVersion || forked.Invocations[0].Node != "work" || forked.Invocations[0].State != 15 {
			t.Fatalf("forked migrated = %+v", forked)
		}
	})

	t.Run("error_and_panic", func(t *testing.T) {
		boom := errors.New("unsupported schema")
		rErr := build(func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], error) {
			return cp, boom
		})
		if _, _, err := rErr.Resume(ctx, oldCP("mig-err"), nil, nil, graph.Options{}); !errors.Is(err, boom) {
			t.Fatalf("migrate error = %v, want %v", err, boom)
		}
		if _, err := rErr.Fork(ctx, "mig-err-fork", oldCP("mig-err"), nil); !errors.Is(err, boom) {
			t.Fatalf("fork migrate error = %v, want %v", err, boom)
		}

		rPanic := build(func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], error) {
			panic("bad migration")
		})
		_, _, err := rPanic.Resume(ctx, oldCP("mig-panic"), nil, nil, graph.Options{})
		var panicErr *graph.PanicError
		if !errors.As(err, &panicErr) || panicErr.Callback != "migrate" {
			t.Fatalf("migrate panic = %v, want PanicError{Callback: migrate}", err)
		}
	})
}

type legacyLoadStore struct {
	graph.Store[int]
	override graph.Checkpoint[int]
}

func (s *legacyLoadStore) Load(_ context.Context, _ string) (graph.Checkpoint[int], error) {
	return s.override, nil
}

type mutexLocker struct {
	mu           sync.Mutex
	locks        map[string]*sync.Mutex
	acquireErr   error
	releaseErr   error
	nilRelease   bool
	releaseCtxOK atomic.Bool
	active       atomic.Int32
	maxActive    atomic.Int32
}

func (l *mutexLocker) Acquire(ctx context.Context, runID string) (func(context.Context) error, error) {
	if l.acquireErr != nil {
		return nil, l.acquireErr
	}
	if l.nilRelease {
		return nil, nil
	}
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]*sync.Mutex)
	}
	rm, ok := l.locks[runID]
	if !ok {
		rm = &sync.Mutex{}
		l.locks[runID] = rm
	}
	l.mu.Unlock()

	rm.Lock()
	cur := l.active.Add(1)
	for {
		prev := l.maxActive.Load()
		if cur <= prev || l.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	return func(relCtx context.Context) error {
		l.releaseCtxOK.Store(relCtx.Err() == nil)
		l.active.Add(-1)
		rm.Unlock()
		return l.releaseErr
	}, nil
}

func TestOptionsLockerSerializationAndErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("serializes_concurrent_calls", func(t *testing.T) {
		var nodeCalls atomic.Int32
		g := graph.New[int]("work")
		node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			nodeCalls.Add(1)
			time.Sleep(15 * time.Millisecond)
			return graph.EndExecution(s + 1), nil
		})
		r := intRunner(t, g)
		store := newMemoryStore(t)
		cp := graph.Checkpoint[int]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         "locked-run",
			DefinitionID:  "numbers-v1",
			Revision:      1,
			NextID:        3,
			Invocations:   []graph.Invocation[int]{{ID: "i1", CallID: "c2", Node: "work", State: 1, Status: graph.InvocationReady}},
		}
		if err := store.Create(ctx, cp); err != nil {
			t.Fatal(err)
		}
		locker := &mutexLocker{}
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range 2 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if idx == 0 {
					_, _, errs[idx] = r.Recover(ctx, "locked-run", nil, store, graph.Options{Locker: locker})
				} else {
					_, _, errs[idx] = r.Resume(ctx, cp, nil, store, graph.Options{Locker: locker})
				}
			}(i)
		}
		wg.Wait()
		if locker.maxActive.Load() != 1 {
			t.Fatalf("locker allowed maxActive=%d concurrent holders", locker.maxActive.Load())
		}
		if nodeCalls.Load() != 1 {
			t.Fatalf("expected serialized node execution once, got %d (errs=%v)", nodeCalls.Load(), errs)
		}
	})

	t.Run("acquire_nil_and_release_errors", func(t *testing.T) {
		g := graph.New[int]("work")
		node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		r := intRunner(t, g)

		acqErr := errors.New("lock unavailable")
		if _, _, err := r.Start(ctx, "l-acq", 1, nil, graph.Options{Locker: &mutexLocker{acquireErr: acqErr}}); !errors.Is(err, acqErr) {
			t.Fatalf("acquire error = %v", err)
		}
		if _, _, err := r.Start(ctx, "l-nil", 1, nil, graph.Options{Locker: &mutexLocker{nilRelease: true}}); err == nil {
			t.Fatal("expected error for nil release func")
		}
		relErr := errors.New("unlock failed")
		if _, _, err := r.Start(ctx, "l-rel", 1, nil, graph.Options{Locker: &mutexLocker{releaseErr: relErr}}); !errors.Is(err, relErr) {
			t.Fatalf("release error = %v", err)
		}
	})

	t.Run("release_gets_uncanceled_context_and_advance", func(t *testing.T) {
		g := graph.New[int]("wait")
		node(t, g, "wait", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.Wait(s, "go"), nil
		})
		if err := graph.RegisterJSONContinuation(g, "go", func(_ context.Context, _ graph.CallInfo, s int, add int) (graph.Transition[int], error) {
			return graph.EndExecution(s + add), nil
		}); err != nil {
			t.Fatal(err)
		}
		r := intRunner(t, g)
		locker := &mutexLocker{}
		exec, _, err := r.Start(ctx, "l-adv", 1, nil, graph.Options{Locker: locker})
		if err != nil {
			t.Fatal(err)
		}
		p := exec.Pending()[0]
		res, err := exec.Advance(ctx, []graph.ResumeInput{{InvocationID: p.InvocationID, CallID: p.CallID, Payload: []byte("4")}}, graph.Options{Locker: locker})
		if err != nil || res.Status != graph.StatusCompleted || *res.Final != 5 || !locker.releaseCtxOK.Load() {
			t.Fatalf("advance locked = %+v, err=%v, ctxOK=%v", res, err, locker.releaseCtxOK.Load())
		}

		// Cancel ctx inside a node callback and verify release still sees an uncanceled context.
		runCtx, cancel := context.WithCancel(ctx)
		gCancel := graph.New[int]("c")
		node(t, gCancel, "c", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			cancel()
			return graph.EndExecution(s), nil
		})
		lockerCancel := &mutexLocker{}
		_, _, _ = intRunner(t, gCancel).Start(runCtx, "l-cancel", 1, nil, graph.Options{Locker: lockerCancel})
		if !lockerCancel.releaseCtxOK.Load() {
			t.Fatal("locker release received canceled context")
		}
	})
}
