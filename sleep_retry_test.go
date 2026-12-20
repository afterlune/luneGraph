package graph_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/internal/filestore"
)

func TestSleepAndSleepUntilDurableAndWaitForTimers(t *testing.T) {
	ctx := context.Background()
	g := graph.New[int]("start")
	node(t, g, "start", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		if s == 0 {
			return graph.Sleep(1, 35*time.Millisecond, "done"), nil
		}
		return graph.SleepUntil(2, time.Now().UTC().Add(35*time.Millisecond), "done"), nil
	})
	node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s + 10), nil
	})
	edge(t, g, "start", "done")
	r := intRunner(t, g)

	// 1. Without WaitForTimers: returns StatusWaiting with NextWakeAt; survives filestore reopen.
	path := filepath.Join(t.TempDir(), "sleep.store")
	store, err := filestore.Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	_, res, err := r.Start(ctx, "sleep-durable", 0, store, graph.Options{})
	if err != nil || res.Status != graph.StatusWaiting || res.NextWakeAt == nil {
		t.Fatalf("sleep start = %+v, %v; want StatusWaiting with NextWakeAt", res, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := filestore.Open(ctx, path, checkpoint.JSON[int]{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, doneRes, err := r.Recover(ctx, "sleep-durable", nil, reopened, graph.Options{WaitForTimers: true})
	if err != nil || doneRes.Status != graph.StatusCompleted || doneRes.Final == nil || *doneRes.Final != 11 {
		t.Fatalf("sleep recover = %+v, %v", doneRes, err)
	}

	// 2. SleepUntil with WaitForTimers in-memory.
	_, untilRes, err := r.Start(ctx, "sleep-until", 1, nil, graph.Options{WaitForTimers: true})
	if err != nil || untilRes.Status != graph.StatusCompleted || untilRes.Final == nil || *untilRes.Final != 12 {
		t.Fatalf("sleep until = %+v, %v", untilRes, err)
	}

	// 3. Invalid negative delay produces TransitionError.
	gBad := graph.New[int]("start")
	node(t, gBad, "start", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.Sleep(s, -time.Millisecond, "done"), nil
	})
	node(t, gBad, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s), nil
	})
	edge(t, gBad, "start", "done")
	var trErr *graph.TransitionError
	if _, _, err := intRunner(t, gBad).Start(ctx, "bad-sleep", 0, nil, graph.Options{}); !errors.As(err, &trErr) {
		t.Fatalf("negative sleep err = %v, want TransitionError", err)
	}
}

func TestNodeAndJoinRetryPolicy(t *testing.T) {
	ctx := context.Background()
	transient := errors.New("temporary")
	permanent := errors.New("permanent")

	t.Run("node_retries_then_succeeds", func(t *testing.T) {
		var attempts []int
		var callIDs []string
		g := graph.New[int]("flaky")
		if err := g.AddNode(graph.NodeSpec[int]{
			Name:    "flaky",
			OnError: graph.FailExecution,
			Retry: graph.RetryPolicy{
				MaxAttempts: 3,
				Initial:     10 * time.Millisecond,
				MaxDelay:    30 * time.Millisecond,
				Multiplier:  2,
				Retryable:   func(err error) bool { return errors.Is(err, transient) },
			},
			Run: func(_ context.Context, call graph.CallInfo, s int) (graph.Transition[int], error) {
				attempts = append(attempts, call.Attempt)
				callIDs = append(callIDs, call.CallID)
				if call.Attempt < 3 {
					return graph.Transition[int]{}, transient
				}
				return graph.EndExecution(s + call.Attempt), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		r := intRunner(t, g)
		_, res, err := r.Start(ctx, "retry-ok", 10, nil, graph.Options{WaitForTimers: true})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 13 {
			t.Fatalf("retry result = %+v, %v", res, err)
		}
		if len(attempts) != 3 || attempts[0] != 1 || attempts[1] != 2 || attempts[2] != 3 {
			t.Fatalf("attempts = %v", attempts)
		}
		if callIDs[0] == callIDs[1] || callIDs[1] == callIDs[2] {
			t.Fatalf("retry attempts reused CallID: %v", callIDs)
		}
	})

	t.Run("node_non_retryable_fails_immediately", func(t *testing.T) {
		var attempts int
		g := graph.New[int]("flaky")
		if err := g.AddNode(graph.NodeSpec[int]{
			Name:    "flaky",
			OnError: graph.FailExecution,
			Retry: graph.RetryPolicy{
				MaxAttempts: 3,
				Initial:     10 * time.Millisecond,
				Retryable:   func(err error) bool { return errors.Is(err, transient) },
			},
			Run: func(_ context.Context, _ graph.CallInfo, _ int) (graph.Transition[int], error) {
				attempts++
				return graph.Transition[int]{}, permanent
			},
		}); err != nil {
			t.Fatal(err)
		}
		_, res, err := intRunner(t, g).Start(ctx, "no-retry", 0, nil, graph.Options{WaitForTimers: true})
		if !errors.Is(err, permanent) || res.Status != graph.StatusFailed || attempts != 1 {
			t.Fatalf("non-retryable = %+v, %v, attempts=%d", res, err, attempts)
		}
	})

	t.Run("join_retries_then_succeeds", func(t *testing.T) {
		var attempts []int
		g := graph.New[int]("fork")
		node(t, g, "fork", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.FanOut(s, graph.Branch[int]{Target: "w", State: 5}), nil
		})
		node(t, g, "w", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.CompleteBranch(s), nil
		})
		if err := g.AddJoin(graph.JoinSpec[int]{
			Name:         "j",
			FanOutSource: "fork",
			OnError:      graph.FailExecution,
			Retry: graph.RetryPolicy{
				MaxAttempts: 2,
				Initial:     10 * time.Millisecond,
			},
			Merge: func(_ context.Context, call graph.CallInfo, p int, branches []graph.BranchResult[int]) (int, error) {
				attempts = append(attempts, call.Attempt)
				if call.Attempt == 1 {
					return 0, transient
				}
				return p + branches[0].State, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		edge(t, g, "fork", "w")
		edge(t, g, "j", "done")
		_, res, err := intRunner(t, g).Start(ctx, "join-retry", 1, nil, graph.Options{WaitForTimers: true})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 6 {
			t.Fatalf("join retry = %+v, %v", res, err)
		}
		if len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
			t.Fatalf("join attempts = %v", attempts)
		}
	})

	t.Run("invalid_retry_policy_rejected", func(t *testing.T) {
		g := graph.New[int]("n")
		if err := g.AddNode(graph.NodeSpec[int]{
			Name:  "n",
			Retry: graph.RetryPolicy{Initial: 50 * time.Millisecond, MaxDelay: 10 * time.Millisecond},
			Run: func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
				return graph.EndExecution(s), nil
			},
		}); err == nil {
			t.Fatal("accepted Initial > MaxDelay")
		}
		if err := g.AddJoin(graph.JoinSpec[int]{
			Name:         "j",
			FanOutSource: "n",
			Retry:        graph.RetryPolicy{MaxAttempts: -1},
			Merge: func(_ context.Context, _ graph.CallInfo, p int, _ []graph.BranchResult[int]) (int, error) {
				return p, nil
			},
		}); err == nil {
			t.Fatal("accepted negative MaxAttempts")
		}
	})
}

func TestContinuationReturnsDynamicTransitions(t *testing.T) {
	g := graph.New[int]("ask")
	node(t, g, "ask", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.Wait(s, "decide"), nil
	})
	node(t, g, "branchA", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s + 100), nil
	})
	edge(t, g, "ask", "branchA")
	if err := graph.RegisterJSONContinuation(g, "decide", func(_ context.Context, _ graph.CallInfo, s int, cmd string) (graph.Transition[int], error) {
		switch cmd {
		case "end":
			return graph.EndExecution(s + 1), nil
		case "wait":
			return graph.Wait(s+2, "decide"), nil
		default:
			return graph.To(s+3, "branchA"), nil
		}
	}); err != nil {
		t.Fatal(err)
	}
	r := intRunner(t, g)
	ctx := context.Background()

	// Dynamic EndExecution straight from Apply (zero extra routing node!).
	exec, _, err := r.Start(ctx, "dyn-end", 10, nil, graph.Options{})
	if err != nil {
		t.Fatal(err)
	}
	w := exec.Pending()[0]
	res, err := exec.Advance(ctx, []graph.ResumeInput{{InvocationID: w.InvocationID, CallID: w.CallID, Payload: []byte(`"end"`)}}, graph.Options{})
	if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 11 {
		t.Fatalf("dyn-end = %+v, %v", res, err)
	}

	// Dynamic re-Wait then route to branchA.
	exec, _, err = r.Start(ctx, "dyn-wait", 10, nil, graph.Options{})
	if err != nil {
		t.Fatal(err)
	}
	w = exec.Pending()[0]
	res, err = exec.Advance(ctx, []graph.ResumeInput{{InvocationID: w.InvocationID, CallID: w.CallID, Payload: []byte(`"wait"`)}}, graph.Options{})
	if err != nil || res.Status != graph.StatusWaiting {
		t.Fatalf("dyn-wait step 1 = %+v, %v", res, err)
	}
	w = exec.Pending()[0]
	res, err = exec.Advance(ctx, []graph.ResumeInput{{InvocationID: w.InvocationID, CallID: w.CallID, Payload: []byte(`"go"`)}}, graph.Options{})
	if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 115 {
		t.Fatalf("dyn-wait step 2 = %+v, %v", res, err)
	}
}
