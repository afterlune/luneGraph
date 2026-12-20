package capacitytest

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	graph "github.com/afterlune/luneGraph"
)

func TestWideRotationAcrossBudgetAndWait(t *testing.T) {
	for _, kind := range []string{"memory", "file"} {
		t.Run(kind, func(t *testing.T) {
			g := graph.New[state]("fork")
			targets := make([]string, 16)
			for i := range targets {
				targets[i] = fmt.Sprintf("branch-%d", i)
			}
			addNode(t, g, "fork", func(_ context.Context, _ graph.CallInfo, s state) (graph.Transition[state], error) {
				return graph.ToTargets(s, targets), nil
			})
			type visit struct {
				branch int
				id     uint64
			}
			var visits []visit // MaxConcurrency=1; read only after each call drains.
			for i, target := range targets {
				addNode(t, g, target, func(_ context.Context, call graph.CallInfo, s state) (graph.Transition[state], error) {
					if err := checkIdentity(call, s); err != nil {
						return graph.Transition[state]{}, err
					}
					id, err := strconv.ParseUint(strings.TrimPrefix(call.InvocationID, "i"), 10, 64)
					if err != nil {
						return graph.Transition[state]{}, err
					}
					visits = append(visits, visit{i, id})
					s.Round++
					s.Values["branch"] = i
					if i == 0 && s.Round == 1 {
						return graph.To(s, target), nil
					}
					if i == 1 && s.Round == 1 {
						return graph.Wait(s, "advance"), nil
					}
					want := 1
					if i < 2 {
						want = 2
					}
					if s.Owner != "rotation" || s.Round != want || (i == 1 && s.Values["inputs"] != 1) {
						return graph.Transition[state]{}, fmt.Errorf("mixed branch state: %+v", s)
					}
					return graph.EndBranch[state](), nil
				})
				addEdge(t, g, "fork", target)
				if i < 2 {
					addEdge(t, g, target, target)
				}
			}
			continuation(t, g, "branch-1")
			r, store := compile(t, g), openStore(t, kind)
			opts := graph.Options{MaxSteps: 1, MaxConcurrency: 1}
			optsStore := store
			outExecution, out, err := r.Start(context.Background(), "rotation", initial("rotation"), optsStore, opts)
			if err != nil || out.Status != graph.StatusBudget || len(mustCheckpoint(outExecution).Invocations) != 17 {
				t.Fatalf("fork: %+v, %v", out, err)
			}
			var waitingID, waitingCallID string
			for step := range 17 {
				outExecution, out, err = r.Recover(context.Background(), "rotation", nil, optsStore, opts)
				want := step
				if step == 16 {
					want = 0
				}
				if err != nil || len(visits) != step+1 || visits[step].branch != want || out.Header.ScheduleCursor != visits[step].id || out.Header.Steps != uint64(step+2) {
					t.Fatalf("step %d: %+v visits=%v, %v", step, out, visits, err)
				}
				for _, inv := range mustCheckpoint(outExecution).Invocations {
					if inv.Status == graph.InvocationWaiting {
						waitingID, waitingCallID = inv.ID, inv.CallID
					}
				}
			}
			if out.Status != graph.StatusWaiting || waitingID == "" {
				t.Fatalf("expected one waiting branch: %+v", out)
			}
			outExecution, out, err = r.Recover(context.Background(), "rotation", []graph.ResumeInput{{InvocationID: waitingID, CallID: waitingCallID, Payload: []byte("1")}}, optsStore, opts)
			if err != nil || out.Status != graph.StatusCompleted || len(visits) != 18 || visits[17].branch != 1 || len(mustCheckpoint(outExecution).Invocations) != 0 || len(mustCheckpoint(outExecution).Groups) != 0 {
				t.Fatalf("continued branch: %+v visits=%v, %v", out, visits, err)
			}
		})
	}
}
