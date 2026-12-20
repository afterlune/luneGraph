package graph_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/checkpoint/memory"
	"github.com/afterlune/luneGraph/internal/filestore"
)

func TestConfigMigrateUpgradesCheckpoints(t *testing.T) {
	migrate := func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
		if cp.FormatVersion == 9 {
			cp.FormatVersion = graph.CheckpointFormatVersion
			for i := range cp.Invocations {
				if cp.Invocations[i].Node == "legacy" {
					cp.Invocations[i].Node = "work"
					cp.Invocations[i].State += 10
				}
			}
			return cp, true, nil
		}
		return cp, false, nil
	}

	build := func(m func(graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error)) *graph.Runner[int] {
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
		rErr := build(func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
			return cp, false, boom
		})
		if _, _, err := rErr.Resume(ctx, oldCP("mig-err"), nil, nil, graph.Options{}); !errors.Is(err, boom) {
			t.Fatalf("migrate error = %v, want %v", err, boom)
		}
		if _, err := rErr.Fork(ctx, "mig-err-fork", oldCP("mig-err"), nil); !errors.Is(err, boom) {
			t.Fatalf("fork migrate error = %v, want %v", err, boom)
		}

		rPanic := build(func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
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

func TestConfigMigrateCrossDefinitionIDPersistsAtomically(t *testing.T) {
	ctx := context.Background()
	var commits atomic.Int64
	migrate := func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
		if cp.DefinitionID == "v1" {
			cp.DefinitionID = "v2"
			// Rename legacy node and drop obsolete invocation i9 atomically.
			kept := cp.Invocations[:0]
			for _, inv := range cp.Invocations {
				if inv.ID == "i9" {
					continue
				}
				if inv.Node == "legacy" {
					inv.Node = "work"
					inv.State += 10
				}
				kept = append(kept, inv)
			}
			cp.Invocations = kept
			return cp, true, nil
		}
		return cp, false, nil
	}
	g := graph.New[int]("work")
	node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s + 1), nil
	})
	r, err := g.Compile(graph.Config[int]{
		DefinitionID: "v2",
		Clone:        graph.ValueClone[int],
		Migrate:      migrate,
	})
	if err != nil {
		t.Fatal(err)
	}
	seedV1 := func(runID string) graph.Checkpoint[int] {
		return graph.Checkpoint[int]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         runID,
			DefinitionID:  "v1",
			Revision:      1,
			NextID:        10,
			Invocations: []graph.Invocation[int]{
				{ID: "i1", CallID: "c2", Node: "legacy", State: 5, Status: graph.InvocationReady},
				{ID: "i9", CallID: "c8", Node: "legacy", State: 99, Status: graph.InvocationReady},
			},
		}
	}

	for _, backend := range []string{"memory", "file"} {
		for _, op := range []string{"recover", "resume"} {
			t.Run(backend+"/"+op, func(t *testing.T) {
				commits.Store(0)
				var base graph.Store[int]
				if backend == "memory" {
					base = newMemoryStore(t)
				} else {
					fs, err := filestore.Open(ctx, filepath.Join(t.TempDir(), "runs.json"), checkpoint.JSON[int]{})
					if err != nil {
						t.Fatal(err)
					}
					defer fs.Close()
					base = fs
				}
				runID := backend + "-" + op
				v1 := seedV1(runID)
				if err := base.Create(ctx, v1); err != nil {
					t.Fatal(err)
				}
				store := &rebindCountingStore{Store: base, commits: &commits}
				var res graph.Result[int]
				if op == "recover" {
					_, res, err = r.Recover(ctx, runID, nil, store, graph.Options{})
				} else {
					_, res, err = r.Resume(ctx, v1, nil, store, graph.Options{})
				}
				if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 16 {
					t.Fatalf("cross-def %s/%s = %+v, err=%v", backend, op, res, err)
				}
				if res.Header.DefinitionID != "v2" || res.Header.Revision != 3 || commits.Load() != 2 {
					t.Fatalf("expected rev=3 (1 migrate + 1 complete) commits=2, got def=%q rev=%d commits=%d", res.Header.DefinitionID, res.Header.Revision, commits.Load())
				}
				// Re-recovering the completed v2 run must not trigger a migration commit.
				commits.Store(0)
				_, again, err := r.Recover(ctx, runID, nil, store, graph.Options{})
				if err != nil || again.Status != graph.StatusCompleted || again.Header.DefinitionID != "v2" || commits.Load() != 0 {
					t.Fatalf("re-recover = %+v, commits=%d, err=%v", again, commits.Load(), err)
				}
			})
		}
	}

	t.Run("conflict_aborts_without_callbacks", func(t *testing.T) {
		base := newMemoryStore(t)
		v1 := seedV1("mig-conflict")
		if err := base.Create(ctx, v1); err != nil {
			t.Fatal(err)
		}
		store := &countingStore[int]{Store: base, failErr: graph.ErrConflict}
		store.failNext.Store(true)
		if _, _, err := r.Recover(ctx, "mig-conflict", nil, store, graph.Options{}); !errors.Is(err, graph.ErrConflict) {
			t.Fatalf("expected ErrConflict on migration commit, got %v", err)
		}
	})

	t.Run("rejects_run_id_or_revision_mutation", func(t *testing.T) {
		store := newMemoryStore(t)
		v1 := seedV1("mig-bad")
		if err := store.Create(ctx, v1); err != nil {
			t.Fatal(err)
		}
		rBadRun, err := g.Compile(graph.Config[int]{
			DefinitionID: "v2",
			Clone:        graph.ValueClone[int],
			Migrate: func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
				cp.RunID = "different"
				return cp, true, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := rBadRun.Recover(ctx, "mig-bad", nil, store, graph.Options{}); !errors.Is(err, graph.ErrInvalidCheckpoint) {
			t.Fatalf("bad RunID migration = %v", err)
		}
		rBadRev, err := g.Compile(graph.Config[int]{
			DefinitionID: "v2",
			Clone:        graph.ValueClone[int],
			Migrate: func(cp graph.Checkpoint[int]) (graph.Checkpoint[int], bool, error) {
				cp.Revision++
				return cp, true, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := rBadRev.Recover(ctx, "mig-bad", nil, store, graph.Options{}); !errors.Is(err, graph.ErrInvalidCheckpoint) {
			t.Fatalf("bad Revision migration = %v", err)
		}
	})
}

type rebindCountingStore struct {
	graph.Store[int]
	commits *atomic.Int64
}

func (s *rebindCountingStore) Commit(ctx context.Context, expected uint64, c graph.Change[int]) error {
	s.commits.Add(1)
	return s.Store.Commit(ctx, expected, c)
}

func TestConfigMigrateDoesNotMutateCallerCheckpoint(t *testing.T) {
	ctx := context.Background()
	type state struct{ M map[string]int }
	clone := func(s state) (state, error) {
		out := make(map[string]int, len(s.M))
		for k, v := range s.M {
			out[k] = v
		}
		return state{M: out}, nil
	}
	mutateInPlace := func(fail bool) func(graph.Checkpoint[state]) (graph.Checkpoint[state], bool, error) {
		return func(cp graph.Checkpoint[state]) (graph.Checkpoint[state], bool, error) {
			cp.Invocations[0].Node = "work"
			cp.Invocations[0].State.M["k"] = 999
			if fail {
				return cp, false, errors.New("migrate failed")
			}
			return cp, true, nil
		}
	}
	makeSrc := func(runID string) graph.Checkpoint[state] {
		return graph.Checkpoint[state]{
			FormatVersion: graph.CheckpointFormatVersion,
			RunID:         runID,
			DefinitionID:  "immut-v1",
			Revision:      1,
			NextID:        3,
			Invocations: []graph.Invocation[state]{
				{ID: "i1", CallID: "c2", Node: "legacy", State: state{M: map[string]int{"k": 1}}, Status: graph.InvocationReady},
			},
		}
	}
	build := func(fail bool) *graph.Runner[state] {
		g := graph.New[state]("work")
		if err := g.AddNode(graph.NodeSpec[state]{
			Name: "work",
			Run: func(_ context.Context, _ graph.CallInfo, s state) (graph.Transition[state], error) {
				return graph.EndExecution(s), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		r, err := g.Compile(graph.Config[state]{DefinitionID: "immut-v1", Clone: clone, Migrate: mutateInPlace(fail)})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	for _, fail := range []bool{false, true} {
		r := build(fail)
		srcFork := makeSrc("fork-src")
		_, err := r.Fork(ctx, "fork-dst", srcFork, nil)
		if (err != nil) != fail {
			t.Fatalf("fork fail=%v err=%v", fail, err)
		}
		if srcFork.Invocations[0].Node != "legacy" || srcFork.Invocations[0].State.M["k"] != 1 {
			t.Fatalf("fork mutated caller checkpoint (fail=%v): %+v", fail, srcFork.Invocations[0])
		}

		srcResume := makeSrc("resume-src")
		_, _, err = r.Resume(ctx, srcResume, nil, nil, graph.Options{})
		if (err != nil) != fail {
			t.Fatalf("resume fail=%v err=%v", fail, err)
		}
		if srcResume.Invocations[0].Node != "legacy" || srcResume.Invocations[0].State.M["k"] != 1 {
			t.Fatalf("resume mutated caller checkpoint (fail=%v): %+v", fail, srcResume.Invocations[0])
		}
	}
}

func TestConfigMigrateNoOpWithFuncFieldDoesNotBumpRevision(t *testing.T) {
	type fnState struct {
		Fn func()
	}
	clone := func(s fnState) (fnState, error) { return s, nil }
	store, err := memory.New[fnState](clone)
	if err != nil {
		t.Fatal(err)
	}
	g := graph.New[fnState]("wait")
	if err := g.AddNode(graph.NodeSpec[fnState]{
		Name: "wait",
		Run: func(_ context.Context, _ graph.CallInfo, s fnState) (graph.Transition[fnState], error) {
			return graph.Wait(s, "go"), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := graph.RegisterJSONContinuation(g, "go", func(_ context.Context, _ graph.CallInfo, s fnState, _ int) (graph.Transition[fnState], error) {
		return graph.EndExecution(s), nil
	}); err != nil {
		t.Fatal(err)
	}
	r, err := g.Compile(graph.Config[fnState]{
		DefinitionID: "fn-state-v1",
		Clone:        clone,
		Migrate: func(cp graph.Checkpoint[fnState]) (graph.Checkpoint[fnState], bool, error) {
			return cp, false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_, paused, err := r.Start(ctx, "fn-run", fnState{Fn: func() {}}, store, graph.Options{})
	if err != nil || paused.Status != graph.StatusWaiting {
		t.Fatalf("start = %+v, %v", paused, err)
	}
	wantRev := paused.Header.Revision
	for i := range 3 {
		_, again, err := r.Recover(ctx, "fn-run", nil, store, graph.Options{})
		if err != nil || again.Status != graph.StatusWaiting || again.Header.Revision != wantRev {
			t.Fatalf("recover %d bumped revision: got rev=%d want=%d err=%v", i, again.Header.Revision, wantRev, err)
		}
	}
}
