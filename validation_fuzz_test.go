package graph_test

import (
	"context"
	"testing"

	graph "github.com/afterlune/luneGraph"
)

// FuzzCheckpointValidation exercises Resume's boundary with malformed position data.
func FuzzCheckpointValidation(f *testing.F) {
	for _, seed := range [][]byte{{}, {0}, {1, 2, 3, 4, 5}, {255, 255, 255, 255, 255}} {
		f.Add(seed)
	}
	g := graph.New[int]("wait")
	if err := g.AddNode(graph.NodeSpec[int]{Name: "wait", Run: func(_ context.Context, _ graph.CallInfo, state int) (graph.Transition[int], error) {
		return graph.Wait(state, "input"), nil
	}}); err != nil {
		f.Fatal(err)
	}
	if err := g.AddEdge("wait", "wait"); err != nil {
		f.Fatal(err)
	}
	if err := graph.RegisterContinuation(g, "input", func([]byte) (int, error) { return 0, nil }, func(_ context.Context, _ graph.CallInfo, state, _ int) (graph.Transition[int], error) {
		return graph.To(state, "wait"), nil
	}); err != nil {
		f.Fatal(err)
	}
	r, err := g.Compile(graph.Config[int]{DefinitionID: "fuzz-v1", Clone: func(state int) (int, error) { return state, nil }})
	if err != nil {
		f.Fatal(err)
	}
	baseExecution, _, err := r.Start(context.Background(), "fuzz-run", 0, nil, graph.Options{})
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		s := mustCheckpoint(baseExecution)
		s.Invocations = append([]graph.Invocation[int](nil), s.Invocations...)
		if len(data) > 0 {
			s.FormatVersion = uint32(data[0])
		}
		if len(data) > 1 {
			s.Invocations[0].Status = graph.InvocationStatus(data[1])
		}
		if len(data) > 2 {
			s.Invocations[0].BranchIndex = int(data[2])
		}
		if len(data) > 3 {
			s.Invocations[0].ID = string(data[3:])
		}
		if len(data) > 4 {
			s.ScheduleCursor = uint64(data[4])
		}
		_, _, _ = r.Resume(context.Background(), s, nil, nil, graph.Options{MaxSteps: 1})
	})
}
