package graph_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
)

type countingStore[S any] struct {
	graph.Store[S]
	commits     atomic.Int64
	commitDelay time.Duration
	failNext    atomic.Bool
	failErr     error
}

func (s *countingStore[S]) Commit(ctx context.Context, expected uint64, change graph.Change[S]) error {
	if s.failNext.Swap(false) {
		return s.failErr
	}
	if s.commitDelay > 0 {
		time.Sleep(s.commitDelay)
	}
	s.commits.Add(1)
	return s.Store.Commit(ctx, expected, change)
}

func TestGroupCommitCoalescesFastPathCompletions(t *testing.T) {
	const width = 8
	var ready atomic.Int32
	release := make(chan struct{})

	g := graph.New[int]("fork")
	targets := make([]string, width)
	node(t, g, "fork", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.ToTargets(s, targets), nil
	})
	node(t, g, "step", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.CompleteBranch(s), nil
	})
	for i := range width {
		name := fmt.Sprintf("w%d", i)
		targets[i] = name
		node(t, g, name, func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			if ready.Add(1) == width {
				close(release)
			}
			<-release
			return graph.To(s+1, "step"), nil
		})
		edge(t, g, "fork", name)
		edge(t, g, name, "step")
	}
	if err := g.AddJoin(graph.JoinSpec[int]{
		Name:         "join",
		FanOutSource: "fork",
		Merge: func(_ context.Context, _ graph.CallInfo, _ int, branches []graph.BranchResult[int]) (int, error) {
			sum := 0
			for _, b := range branches {
				if b.OK() {
					sum += b.State
				}
			}
			return sum, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s), nil
	})
	edge(t, g, "step", "join")
	edge(t, g, "join", "done")

	var mu sync.Mutex
	committed := make(map[string]int)
	obs := graph.ObserverFunc(func(_ context.Context, e graph.Event) {
		if e.Operation == graph.OperationNode && e.Phase == graph.PhaseResolved && e.Outcome == graph.OutcomeCommitted {
			mu.Lock()
			committed[e.CallID]++
			mu.Unlock()
		}
	})

	store := &countingStore[int]{Store: newMemoryStore(t), commitDelay: 2 * time.Millisecond}
	r := intRunner(t, g)
	_, res, err := r.Start(context.Background(), "batch-ok", 1, store, graph.Options{
		MaxConcurrency: width,
		MaxCommitBatch: width,
		Observer:       obs,
	})
	if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != width*2 {
		t.Fatalf("batch start = %+v, err=%v", res, err)
	}
	// Expected steps: 1 (fork) + width (w*) + width (step) + 1 (done) = 2*width + 2.
	wantSteps := uint64(2*width + 2)
	if res.Header.Steps != wantSteps {
		t.Fatalf("steps = %d, want %d", res.Header.Steps, wantSteps)
	}
	if commits := store.commits.Load(); commits >= int64(wantSteps) {
		t.Fatalf("expected group commit to coalesce writes, got commits=%d for steps=%d", commits, wantSteps)
	}
	if len(committed) != int(wantSteps) {
		t.Fatalf("observer resolved %d committed node calls, want %d", len(committed), wantSteps)
	}
	for id, n := range committed {
		if n != 1 {
			t.Fatalf("call %q resolved committed %d times", id, n)
		}
	}
}

func TestGroupCommitConflictRollsBackAndPreservesNonBatchable(t *testing.T) {
	t.Run("negative_max_commit_batch_rejected", func(t *testing.T) {
		g := graph.New[int]("n")
		node(t, g, "n", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		_, _, err := intRunner(t, g).Start(context.Background(), "neg-batch", 0, nil, graph.Options{MaxCommitBatch: -1})
		if err == nil {
			t.Fatal("expected error for negative MaxCommitBatch")
		}
	})

	t.Run("conflict_re_enqueues_batch", func(t *testing.T) {
		const width = 4
		var ready atomic.Int32
		release := make(chan struct{})
		g := graph.New[int]("fork")
		targets := make([]string, width)
		node(t, g, "fork", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.ToTargets(s, targets), nil
		})
		for i := range width {
			name := fmt.Sprintf("b%d", i)
			targets[i] = name
			node(t, g, name, func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
				if ready.Add(1) == width {
					close(release)
				}
				<-release
				time.Sleep(5 * time.Millisecond)
				return graph.EndBranch[int](), nil
			})
			edge(t, g, "fork", name)
		}
		base := newMemoryStore(t)
		store := &countingStore[int]{Store: base, failErr: graph.ErrConflict}
		var once sync.Once
		obs := graph.ObserverFunc(func(_ context.Context, e graph.Event) {
			if e.Operation == graph.OperationNode && e.Phase == graph.PhaseFinished && e.Node == "b0" {
				once.Do(func() { store.failNext.Store(true) })
			}
		})
		exec, res, err := intRunner(t, g).Start(context.Background(), "batch-conflict", 0, store, graph.Options{
			MaxConcurrency: width,
			MaxCommitBatch: width,
			Observer:       obs,
		})
		if !errors.Is(err, graph.ErrConflict) || res.Status != graph.StatusFailed {
			t.Fatalf("conflict = %+v, err=%v", res, err)
		}
		// Recovering from the store should finish cleanly without losing any branch.
		_, recovered, err := intRunner(t, g).Recover(context.Background(), "batch-conflict", nil, base, graph.Options{MaxConcurrency: width, MaxCommitBatch: width})
		if err != nil || recovered.Status != graph.StatusCompleted {
			t.Fatalf("recover after conflict = %+v, err=%v (live=%+v)", recovered, err, mustCheckpoint(exec).Header())
		}
	})

	t.Run("mixed_batchable_and_wait", func(t *testing.T) {
		const width = 4
		var ready atomic.Int32
		release := make(chan struct{})
		g := graph.New[int]("fork")
		targets := make([]string, width)
		node(t, g, "fork", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.ToTargets(s, targets), nil
		})
		for i := range width {
			name := fmt.Sprintf("m%d", i)
			targets[i] = name
			idx := i
			node(t, g, name, func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
				if ready.Add(1) == width {
					close(release)
				}
				<-release
				if idx == width-1 {
					return graph.Wait(s+1, "cont"), nil
				}
				return graph.CompleteBranch(s + 1), nil
			})
			edge(t, g, "fork", name)
		}
		if err := graph.RegisterJSONContinuation(g, "cont", func(_ context.Context, _ graph.CallInfo, s int, v int) (graph.Transition[int], error) {
			return graph.CompleteBranch(s + v), nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := g.AddJoin(graph.JoinSpec[int]{
			Name:         "j",
			FanOutSource: "fork",
			Merge: func(_ context.Context, _ graph.CallInfo, _ int, branches []graph.BranchResult[int]) (int, error) {
				sum := 0
				for _, b := range branches {
					sum += b.State
				}
				return sum, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		edge(t, g, "j", "done")

		store := &countingStore[int]{Store: newMemoryStore(t), commitDelay: 2 * time.Millisecond}
		exec, paused, err := intRunner(t, g).Start(context.Background(), "mixed-batch", 0, store, graph.Options{
			MaxConcurrency: width,
			MaxCommitBatch: width,
		})
		if err != nil || paused.Status != graph.StatusWaiting {
			t.Fatalf("mixed pause = %+v, err=%v", paused, err)
		}
		pending := exec.Pending()
		if len(pending) != 1 {
			t.Fatalf("pending = %+v, want 1", pending)
		}
		done, err := exec.Advance(context.Background(), []graph.ResumeInput{{
			InvocationID: pending[0].InvocationID,
			CallID:       pending[0].CallID,
			Payload:      []byte("10"),
		}}, graph.Options{MaxConcurrency: width, MaxCommitBatch: width})
		if err != nil || done.Status != graph.StatusCompleted || done.Final == nil || *done.Final != width+10 {
			t.Fatalf("mixed done = %+v, err=%v", done, err)
		}
	})
}

func TestCallInfoEmitStreaming(t *testing.T) {
	// CallInfo must remain comparable with ==.
	var a, b graph.CallInfo
	if a != b {
		t.Fatal("zero CallInfo values should be equal")
	}

	g := graph.New[int]("fork")
	node(t, g, "fork", func(ctx context.Context, call graph.CallInfo, s int) (graph.Transition[int], error) {
		call.Emit(ctx, "progress", "forking")
		return graph.FanOut(s, graph.Branch[int]{Target: "w", State: 1}), nil
	})
	node(t, g, "w", func(ctx context.Context, call graph.CallInfo, s int) (graph.Transition[int], error) {
		call.Emit(ctx, "token", "hello")
		return graph.Wait(s, "go"), nil
	})
	if err := graph.RegisterJSONContinuation(g, "go", func(ctx context.Context, call graph.CallInfo, s int, add int) (graph.Transition[int], error) {
		call.Emit(ctx, "delta", add)
		return graph.CompleteBranch(s + add), nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := g.AddJoin(graph.JoinSpec[int]{
		Name:         "j",
		FanOutSource: "fork",
		Merge: func(ctx context.Context, call graph.CallInfo, _ int, branches []graph.BranchResult[int]) (int, error) {
			call.Emit(ctx, "merged", len(branches))
			return branches[0].State, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s), nil
	})
	edge(t, g, "fork", "w")
	edge(t, g, "j", "done")

	r := intRunner(t, g)
	ctx := context.Background()

	// Without Observer: Emit is a no-op and succeeds cleanly.
	execNoObs, _, err := r.Start(ctx, "emit-noop", 0, nil, graph.Options{})
	if err != nil {
		t.Fatal(err)
	}
	pNoObs := execNoObs.Pending()[0]
	doneNoObs, err := execNoObs.Advance(ctx, []graph.ResumeInput{{InvocationID: pNoObs.InvocationID, CallID: pNoObs.CallID, Payload: []byte("2")}}, graph.Options{})
	if err != nil || doneNoObs.Status != graph.StatusCompleted || *doneNoObs.Final != 3 {
		t.Fatalf("no-obs emit = %+v, %v", doneNoObs, err)
	}

	// With Observer: Emit delivers OperationEmit events from node, apply, and join.
	var mu sync.Mutex
	var emits []graph.Event
	obs := graph.ObserverFunc(func(_ context.Context, e graph.Event) {
		if e.Operation == graph.OperationEmit {
			mu.Lock()
			emits = append(emits, e)
			mu.Unlock()
		}
	})
	exec, _, err := r.Start(ctx, "emit-obs", 0, nil, graph.Options{Observer: obs})
	if err != nil {
		t.Fatal(err)
	}
	p := exec.Pending()[0]
	done, err := exec.Advance(ctx, []graph.ResumeInput{{InvocationID: p.InvocationID, CallID: p.CallID, Payload: []byte("4")}}, graph.Options{Observer: obs})
	if err != nil || done.Status != graph.StatusCompleted || *done.Final != 5 {
		t.Fatalf("obs emit = %+v, %v", done, err)
	}
	if len(emits) != 4 {
		t.Fatalf("emits count = %d, want 4: %+v", len(emits), emits)
	}
	want := []struct {
		kind    string
		payload any
	}{
		{"progress", "forking"},
		{"token", "hello"},
		{"delta", 4},
		{"merged", 1},
	}
	for i, w := range want {
		if emits[i].StreamKind != w.kind || emits[i].StreamPayload != w.payload || emits[i].Phase != graph.PhaseFinished || emits[i].CallID == "" {
			t.Fatalf("emit[%d] = %+v, want kind=%q payload=%v", i, emits[i], w.kind, w.payload)
		}
	}

	// Zero-alloc no-op check on a zero CallInfo.
	var zero graph.CallInfo
	if allocs := testing.AllocsPerRun(100, func() { zero.Emit(ctx, "tick", 1) }); allocs != 0 {
		t.Fatalf("zero CallInfo.Emit allocated: %v", allocs)
	}
}
