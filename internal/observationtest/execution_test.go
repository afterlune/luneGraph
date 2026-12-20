package observationtest

import (
	"context"
	"errors"
	"reflect"
	"testing"

	graph "github.com/afterlune/luneGraph"
)

func TestLoopBudgetAndResumeEvents(t *testing.T) {
	g := graph.New[int]("step")
	node(t, g, "step", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		if s == 2 {
			return graph.EndExecution(s + 1), nil
		}
		return graph.To(s+1, "step"), nil
	})
	edge(t, g, "step", "step")
	r := compile(t, g)
	log := &recorder{}
	firstExecution, first, err := r.Start(context.Background(), "loop", 0, nil, graph.Options{MaxSteps: 1, Observer: log})
	if err != nil || first.Status != graph.StatusBudget {
		t.Fatalf("start = %+v, %v", first, err)
	}
	initial := log.snapshot()
	checkCall(t, initial, graph.OperationStart, first, err)
	nodes := finished(initial, graph.OperationNode)
	if len(nodes) != 1 || nodes[0].CallID != "c2" || nodes[0].Revision != 1 || nodes[0].Action != graph.ActionContinue {
		t.Fatalf("node = %+v", nodes)
	}
	_, second, err := r.Resume(context.Background(), mustCheckpoint(firstExecution), nil, nil, graph.Options{Observer: log})
	if err != nil || second.Status != graph.StatusCompleted || *second.Final != 3 {
		t.Fatalf("resume = %+v, %v", second, err)
	}
	remaining := log.snapshot()[len(initial):]
	checkCall(t, remaining, graph.OperationResume, second, err)
	if initial[0].OperationID == remaining[0].OperationID {
		t.Fatal("operation ID reused")
	}
	seen := map[string]bool{}
	for _, e := range finished(log.snapshot(), graph.OperationNode) {
		if seen[e.CallID] || e.InvocationID != "i1" {
			t.Fatalf("node identity = %+v", e)
		}
		seen[e.CallID] = true
	}
	if len(seen) != 3 || len(finished(log.snapshot(), graph.OperationCommit)) != 0 {
		t.Fatal("wrong node or store count")
	}
}

func TestAdvanceAndResumeHaveDistinctOperations(t *testing.T) {
	g := graph.New[int]("wait")
	node(t, g, "wait", func(_ context.Context, _ graph.CallInfo, state int) (graph.Transition[int], error) {
		return graph.Wait(state, "input"), nil
	})
	node(t, g, "done", func(_ context.Context, _ graph.CallInfo, state int) (graph.Transition[int], error) {
		return graph.EndExecution(state), nil
	})
	edge(t, g, "wait", "done")
	if err := graph.RegisterJSONContinuation(g, "input", func(_ context.Context, _ graph.CallInfo, state, input int) (graph.Transition[int], error) {
		return graph.To(state+input, "done"), nil
	}); err != nil {
		t.Fatal(err)
	}
	r := compile(t, g)
	log := &recorder{}
	execution, first, err := r.Start(context.Background(), "advance-operation", 4, nil, graph.Options{Observer: log})
	if err != nil || first.Status != graph.StatusWaiting {
		t.Fatalf("start = %+v, %v", first, err)
	}
	events := log.snapshot()
	checkCall(t, events, graph.OperationStart, first, err)

	advanced, err := execution.Advance(context.Background(), nil, graph.Options{Observer: log})
	if err != nil || advanced.Status != graph.StatusWaiting {
		t.Fatalf("advance = %+v, %v", advanced, err)
	}
	advanceEvents := log.snapshot()[len(events):]
	checkCall(t, advanceEvents, graph.OperationAdvance, advanced, err)

	pending := execution.Pending()[0]
	_, completed, err := r.Resume(context.Background(), mustCheckpoint(execution), []graph.ResumeInput{{
		InvocationID: pending.InvocationID,
		CallID:       pending.CallID,
		Payload:      []byte("3"),
	}}, nil, graph.Options{Observer: log})
	if err != nil || completed.Status != graph.StatusCompleted {
		t.Fatalf("resume = %+v, %v", completed, err)
	}
	resumeEvents := log.snapshot()[len(events)+len(advanceEvents):]
	checkCall(t, resumeEvents, graph.OperationResume, completed, err)
}

func TestObserverPanicsDoNotChangeExecution(t *testing.T) {
	r := singleRunner(t)
	_, baseline, baseErr := r.Start(context.Background(), "same", 4, memoryStore(t), graph.Options{})
	log := &recorder{}
	opts := graph.Options{Observer: graph.ObserverFunc(func(ctx context.Context, e graph.Event) {
		log.Observe(ctx, e)
		panic("observer failure")
	})}
	optsStore := memoryStore(t)
	_, actual, err := r.Start(context.Background(), "same", 4, optsStore, opts)
	if err != baseErr || !reflect.DeepEqual(actual, baseline) {
		t.Fatalf("changed outcome: %+v, %v", actual, err)
	}
	checkCall(t, log.snapshot(), graph.OperationStart, actual, err)
	if len(log.snapshot()) != 9 {
		t.Fatalf("deliveries stopped after panic: %+v", log.snapshot())
	}
}

func TestFailureAndValidationEvents(t *testing.T) {
	for _, name := range []string{"panic", "invalid transition", "invalid options", "cancelled"} {
		t.Run(name, func(t *testing.T) {
			g := graph.New[int]("work")
			spec := graph.NodeSpec[int]{Name: "work", OnError: graph.FailExecution, Run: func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
				if name == "panic" {
					panic("callback failure")
				}
				if name == "invalid transition" {
					return graph.To(s, "missing"), nil
				}
				return graph.EndExecution(s), nil
			}}
			if err := g.AddNode(spec); err != nil {
				t.Fatal(err)
			}
			log := &recorder{}
			opts := graph.Options{Observer: log}
			optsStore := memoryStore(t)

			ctx := context.Background()
			if name == "invalid options" {
				opts.MaxSteps = -1
			}
			if name == "cancelled" {
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
			}
			_, result, err := compile(t, g).Start(ctx, "failure", 0, optsStore, opts)
			if err == nil {
				t.Fatal("missing error")
			}
			checkCall(t, log.snapshot(), graph.OperationStart, result, err)
			nodes := finished(log.snapshot(), graph.OperationNode)
			switch name {
			case "panic":
				var panicErr *graph.PanicError
				if len(nodes) != 1 || !errors.As(nodes[0].Err, &panicErr) || !result.Header.Completed {
					t.Fatalf("panic outcome: %+v", result)
				}
			case "invalid transition":
				var transitionErr *graph.TransitionError
				if !errors.As(err, &transitionErr) || len(nodes) != 1 || nodes[0].Err != nil || result.Header.Completed || result.Header.Revision != 1 {
					t.Fatalf("transition outcome: %+v", result)
				}
			default:
				if len(log.snapshot()) != 2 {
					t.Fatal("callbacks/store ran before validation")
				}
			}
		})
	}
}

func TestCloneFailureAndInvalidCheckpointEvents(t *testing.T) {
	g := graph.New[int]("work")
	node(t, g, "work", func(_ context.Context, _ graph.CallInfo, s int) (graph.Transition[int], error) {
		return graph.EndExecution(s), nil
	})
	boom := errors.New("clone failure")
	r, err := g.Compile(graph.Config[int]{DefinitionID: "observation-v1", Clone: func(int) (int, error) { return 0, boom }})
	if err != nil {
		t.Fatal(err)
	}
	log := &recorder{}
	_, result, err := r.Start(context.Background(), "clone", 0, nil, graph.Options{Observer: log})
	if !errors.Is(err, boom) || len(log.snapshot()) != 2 {
		t.Fatalf("clone result: %+v, %v", result, err)
	}
	checkCall(t, log.snapshot(), graph.OperationStart, result, err)
	log = &recorder{}
	_, result, err = singleRunner(t).Resume(context.Background(), graph.Checkpoint[int]{RunID: "invalid"}, nil, nil, graph.Options{Observer: log})
	if !errors.Is(err, graph.ErrInvalidCheckpoint) {
		t.Fatal(err)
	}
	checkCall(t, log.snapshot(), graph.OperationResume, result, err)
}
