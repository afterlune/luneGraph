package graph_test

import (
	"context"
	"errors"
	"testing"

	graph "github.com/afterlune/luneGraph"
)

func TestExecutionConcurrentUseGuard(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	g := graph.New[int]("wait")
	node(t, g, "wait", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.Wait(s, "go"), nil
	})
	node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		close(entered)
		<-release
		return graph.EndExecution(s), nil
	})
	edge(t, g, "wait", "work")
	if err := graph.RegisterJSONContinuation(g, "go", func(_ context.Context, _ graph.CallInfo, s, p int) (graph.Transition[int], error) {
		return graph.To(s+p, "work"), nil
	}); err != nil {
		t.Fatal(err)
	}
	r := intRunner(t, g)
	exec, res, err := r.Start(context.Background(), "guard-run", 1, nil, graph.Options{})
	if err != nil || res.Status != graph.StatusWaiting {
		t.Fatalf("start = %+v, %v", res, err)
	}
	waiting := exec.Pending()
	if len(waiting) != 1 {
		t.Fatalf("pending = %+v", waiting)
	}
	input := []graph.ResumeInput{{InvocationID: waiting[0].InvocationID, CallID: waiting[0].CallID, Payload: []byte("4")}}

	done := make(chan struct {
		res graph.Result[int]
		err error
	}, 1)
	go func() {
		out, advErr := exec.Advance(context.Background(), input, graph.Options{})
		done <- struct {
			res graph.Result[int]
			err error
		}{out, advErr}
	}()

	<-entered
	if _, advErr := exec.Advance(context.Background(), nil, graph.Options{}); !errors.Is(advErr, graph.ErrConcurrentExecution) {
		t.Fatalf("concurrent Advance err = %v, want ErrConcurrentExecution", advErr)
	}
	if _, cpErr := exec.Checkpoint(); !errors.Is(cpErr, graph.ErrConcurrentExecution) {
		t.Fatalf("concurrent Checkpoint err = %v, want ErrConcurrentExecution", cpErr)
	}
	if got := exec.Pending(); got != nil {
		t.Fatalf("concurrent Pending = %+v, want nil", got)
	}

	close(release)
	first := <-done
	if first.err != nil || first.res.Status != graph.StatusCompleted || first.res.Final == nil || *first.res.Final != 5 {
		t.Fatalf("first Advance = %+v, %v", first.res, first.err)
	}
	// Handle is unlocked again after Advance returns.
	if _, err := exec.Advance(context.Background(), nil, graph.Options{}); !errors.Is(err, graph.ErrRunCompleted) {
		t.Fatalf("post-completion Advance err = %v, want ErrRunCompleted", err)
	}
}
