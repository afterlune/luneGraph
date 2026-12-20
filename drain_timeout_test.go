package graph_test

import (
	"context"
	"errors"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
)

func TestDrainTimeoutValidationAndUnresponsiveCallbacks(t *testing.T) {
	gSimple := graph.New[int]("start")
	node(t, gSimple, "start", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s), nil
	})
	simpleRunner := intRunner(t, gSimple)
	if _, _, err := simpleRunner.Start(context.Background(), "neg-drain", 0, nil, graph.Options{DrainTimeout: -time.Millisecond}); err == nil {
		t.Fatal("accepted negative DrainTimeout")
	}

	t.Run("speculative_pruning_detaches_stuck_worker_and_releases_limiter", func(t *testing.T) {
		release := make(chan struct{})
		stuckStarted := make(chan struct{})
		g := graph.New[int]("dispatch")
		node(t, g, "dispatch", func(_ context.Context, _ graph.CallInfo, parent int) (graph.Transition[int], error) {
			return graph.FanOut(parent,
				graph.Branch[int]{Target: "fast", State: 10},
				graph.Branch[int]{Target: "stuck", State: 20},
			), nil
		})
		node(t, g, "fast", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			<-stuckStarted
			return graph.CompleteBranch(s), nil
		})
		node(t, g, "stuck", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			close(stuckStarted)
			<-release // Intentionally ignore ctx cancellation.
			return graph.CompleteBranch(s), nil
		})
		if err := g.AddJoin(graph.JoinSpec[int]{
			Name:         "join",
			FanOutSource: "dispatch",
			Quorum:       1,
			OnError:      graph.FailExecution,
			Merge: func(_ context.Context, _ graph.CallInfo, p int, branches []graph.BranchResult[int]) (int, error) {
				return p + branches[0].State, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		edge(t, g, "dispatch", "fast")
		edge(t, g, "dispatch", "stuck")
		edge(t, g, "join", "done")

		limiter, err := graph.NewLimiter(2)
		if err != nil {
			t.Fatal(err)
		}
		r := intRunner(t, g)
		start := time.Now()
		_, res, err := r.Start(context.Background(), "drain-prune", 1, nil, graph.Options{
			MaxConcurrency: 2,
			Limiter:        limiter,
			DrainTimeout:   40 * time.Millisecond,
		})
		if !errors.Is(err, graph.ErrDrainTimeout) || res.Status != graph.StatusFailed {
			t.Fatalf("result = %+v, err = %v; want StatusFailed with ErrDrainTimeout", res, err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("drain timed out too slowly: %v", elapsed)
		}
		// Unblock the detached worker and verify both limiter permits become available again.
		close(release)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_, okRes, err := simpleRunner.Start(ctx, "after-release-1", 7, nil, graph.Options{MaxConcurrency: 2, Limiter: limiter})
		if err != nil || okRes.Status != graph.StatusCompleted {
			t.Fatalf("post-release run = %+v, %v", okRes, err)
		}
	})

	t.Run("cooperative_exit_before_deadline_succeeds", func(t *testing.T) {
		started := make(chan struct{})
		g := graph.New[int]("dispatch")
		node(t, g, "dispatch", func(_ context.Context, _ graph.CallInfo, parent int) (graph.Transition[int], error) {
			return graph.FanOut(parent,
				graph.Branch[int]{Target: "fast", State: 10},
				graph.Branch[int]{Target: "coop", State: 20},
			), nil
		})
		node(t, g, "fast", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			<-started
			return graph.CompleteBranch(s), nil
		})
		node(t, g, "coop", func(ctx context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			close(started)
			<-ctx.Done()
			return graph.Transition[int]{}, ctx.Err()
		})
		if err := g.AddJoin(graph.JoinSpec[int]{
			Name:         "join",
			FanOutSource: "dispatch",
			Quorum:       1,
			OnError:      graph.FailExecution,
			Merge: func(_ context.Context, _ graph.CallInfo, p int, branches []graph.BranchResult[int]) (int, error) {
				return p + branches[0].State, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		node(t, g, "done", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			return graph.EndExecution(s), nil
		})
		edge(t, g, "dispatch", "fast")
		edge(t, g, "dispatch", "coop")
		edge(t, g, "join", "done")

		r := intRunner(t, g)
		_, res, err := r.Start(context.Background(), "drain-coop", 1, nil, graph.Options{
			MaxConcurrency: 2,
			DrainTimeout:   time.Second,
		})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || *res.Final != 11 {
			t.Fatalf("cooperative drain = %+v, %v", res, err)
		}
	})

	t.Run("outer_cancel_with_stuck_worker_returns_cancelled_and_drain_timeout", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)
		g := graph.New[int]("stuck")
		node(t, g, "stuck", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
			close(started)
			<-release
			return graph.EndExecution(s), nil
		})
		r := intRunner(t, g)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-started
			cancel()
		}()
		_, res, err := r.Start(ctx, "drain-cancel", 1, nil, graph.Options{
			MaxConcurrency: 2,
			DrainTimeout:   30 * time.Millisecond,
		})
		if !errors.Is(err, context.Canceled) || !errors.Is(err, graph.ErrDrainTimeout) || res.Status != graph.StatusCancelled {
			t.Fatalf("cancel drain = %+v, err = %v", res, err)
		}
	})
}
