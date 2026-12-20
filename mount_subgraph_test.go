package graph_test

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"strings"
	"testing"
	"time"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/internal/filestore"
)

type mountParentState struct {
	Shared map[string]int
	Score  int
	Done   bool
}

type mountChildState struct {
	Value int
}

type mountGrandchildState struct {
	Text string
}

func cloneMountParent(s mountParentState) (mountParentState, error) {
	return mountParentState{
		Shared: maps.Clone(s.Shared),
		Score:  s.Score,
		Done:   s.Done,
	}, nil
}

func TestMountSubgraphFanOutJoinContinuationAndDurability(t *testing.T) {
	child := graph.New[mountChildState]("dispatch")
	if err := child.AddNode(graph.NodeSpec[mountChildState]{
		Name:    "dispatch",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
			return graph.FanOut(c,
				graph.Branch[mountChildState]{Target: "work", State: mountChildState{Value: c.Value + 1}},
				graph.Branch[mountChildState]{Target: "work", State: mountChildState{Value: c.Value + 2}},
			), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddNode(graph.NodeSpec[mountChildState]{
		Name:    "work",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
			return graph.CompleteBranch(mountChildState{Value: c.Value * 10}), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddJoin(graph.JoinSpec[mountChildState]{
		Name:         "merge",
		FanOutSource: "dispatch",
		OnError:      graph.FailExecution,
		CanMerge: func(_ mountChildState, branches []graph.BranchResult[mountChildState]) bool {
			for _, b := range branches {
				if !b.Resolved() {
					return false
				}
			}
			return true
		},
		Merge: func(_ context.Context, _ graph.CallInfo, p mountChildState, branches []graph.BranchResult[mountChildState]) (mountChildState, error) {
			total := p.Value
			for _, b := range branches {
				if b.OK() {
					total += b.State.Value
				}
			}
			return mountChildState{Value: total}, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddNode(graph.NodeSpec[mountChildState]{
		Name:    "wait",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
			return graph.Wait(c, "add"), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddNode(graph.NodeSpec[mountChildState]{
		Name:    "exit",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
			return graph.Return(c), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := graph.RegisterContinuationSpec(child, graph.ContinuationSpec[mountChildState, int]{
		Key:    "add",
		Decode: graph.JSONDecode[int],
		Apply: func(_ context.Context, _ graph.CallInfo, c mountChildState, delta int) (graph.Transition[mountChildState], error) {
			c.Value += delta
			return graph.To(c, "exit"), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddEdge("dispatch", "work"); err != nil {
		t.Fatal(err)
	}
	if err := child.AddEdge("merge", "wait"); err != nil {
		t.Fatal(err)
	}
	if err := child.AddEdge("wait", "exit"); err != nil {
		t.Fatal(err)
	}

	parent := graph.New[mountParentState]("begin")
	if err := parent.AddNode(graph.NodeSpec[mountParentState]{
		Name:    "begin",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, p mountParentState) (graph.Transition[mountParentState], error) {
			return graph.To(p, "sub"), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := graph.MountSubgraph(parent, "sub", child, graph.SubgraphAdapter[mountParentState, mountChildState]{
		Extract: func(p mountParentState) (mountChildState, error) { return mountChildState{Value: p.Score}, nil },
		Inject: func(p mountParentState, c mountChildState) (mountParentState, error) {
			if p.Shared == nil {
				p.Shared = map[string]int{}
			}
			// Mutating p.Shared verifies parentClone isolates sibling branches on FanOut.
			p.Shared["last"] = c.Value
			p.Score = c.Value
			return p, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := parent.AddNode(graph.NodeSpec[mountParentState]{
		Name:    "finish",
		OnError: graph.FailExecution,
		Run: func(_ context.Context, _ graph.CallInfo, p mountParentState) (graph.Transition[mountParentState], error) {
			p.Done = true
			return graph.EndExecution(p), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := parent.AddEdge("begin", "sub"); err != nil {
		t.Fatal(err)
	}
	if err := parent.AddEdge("sub", "finish"); err != nil {
		t.Fatal(err)
	}

	mermaid, err := parent.ExportMermaid()
	if err != nil || !strings.Contains(mermaid, "sub") {
		t.Fatalf("builder ExportMermaid = %q, %v", mermaid, err)
	}

	r, err := parent.Compile(graph.Config[mountParentState]{DefinitionID: "mount-hetero-v1", Clone: cloneMountParent})
	if err != nil {
		t.Fatal(err)
	}
	if diagram := r.ExportMermaid(); !strings.Contains(diagram, "sub/dispatch") {
		t.Fatalf("runner ExportMermaid = %q", diagram)
	}

	storePath := filepath.Join(t.TempDir(), "mount.store")
	store, err := filestore.Open(context.Background(), storePath, checkpoint.JSON[mountParentState]{})
	if err != nil {
		t.Fatal(err)
	}
	exec, res, err := r.Start(context.Background(), "mount-run", mountParentState{Shared: map[string]int{"init": 1}, Score: 3}, store, graph.Options{MaxConcurrency: 2})
	if err != nil || res.Status != graph.StatusWaiting {
		t.Fatalf("start = %+v, %v", res, err)
	}
	w := exec.Pending()[0]
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := filestore.Open(context.Background(), storePath, checkpoint.JSON[mountParentState]{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, finalRes, err := r.Recover(context.Background(), "mount-run", []graph.ResumeInput{{
		InvocationID: w.InvocationID,
		CallID:       w.CallID,
		Payload:      []byte("7"),
	}}, reopened, graph.Options{MaxConcurrency: 2})
	// Initial Score=3; branches (3+1)*10=40, (3+2)*10=50; Merge=3+40+50=93; Apply(+7)=100.
	if err != nil || finalRes.Status != graph.StatusCompleted || finalRes.Final == nil || !finalRes.Final.Done || finalRes.Final.Score != 100 || finalRes.Final.Shared["init"] != 1 {
		t.Fatalf("recovered = %+v, %v", finalRes, err)
	}
}

func TestMountSubgraphNestedAndValidationAndErrors(t *testing.T) {
	// Nested P -> C -> D heterogeneous mount + EndBranch inside child.
	grandchild := graph.New[mountGrandchildState]("gc")
	if err := grandchild.AddNode(graph.NodeSpec[mountGrandchildState]{
		Name: "gc",
		Run: func(_ context.Context, _ graph.CallInfo, g mountGrandchildState) (graph.Transition[mountGrandchildState], error) {
			return graph.Return(mountGrandchildState{Text: g.Text + "!"}), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	child := graph.New[mountChildState]("mount_gc")
	if err := graph.MountSubgraph(child, "mount_gc", grandchild, graph.SubgraphAdapter[mountChildState, mountGrandchildState]{
		Extract: func(c mountChildState) (mountGrandchildState, error) { return mountGrandchildState{Text: "ok"}, nil },
		Inject: func(c mountChildState, g mountGrandchildState) (mountChildState, error) {
			if g.Text == "ok!" {
				c.Value += 10
			}
			return c, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddNode(graph.NodeSpec[mountChildState]{
		Name: "after_gc",
		Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
			if c.Value < 0 {
				return graph.EndBranch[mountChildState](), nil
			}
			return graph.Return(c), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := child.AddEdge("mount_gc", "after_gc"); err != nil {
		t.Fatal(err)
	}

	parent := graph.New[mountParentState]("mid")
	if err := graph.MountSubgraph(parent, "mid", child, graph.SubgraphAdapter[mountParentState, mountChildState]{
		Extract: func(p mountParentState) (mountChildState, error) { return mountChildState{Value: p.Score}, nil },
		Inject: func(p mountParentState, c mountChildState) (mountParentState, error) {
			p.Score = c.Value
			return p, nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := parent.AddNode(graph.NodeSpec[mountParentState]{
		Name: "end",
		Run: func(_ context.Context, _ graph.CallInfo, p mountParentState) (graph.Transition[mountParentState], error) {
			return graph.EndExecution(p), nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := parent.AddEdge("mid", "end"); err != nil {
		t.Fatal(err)
	}
	r, err := parent.Compile(graph.Config[mountParentState]{DefinitionID: "nested-mount-v1", Clone: cloneMountParent})
	if err != nil {
		t.Fatal(err)
	}
	_, res, err := r.Start(context.Background(), "nested", mountParentState{Score: 2}, nil, graph.Options{})
	if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || res.Final.Score != 12 {
		t.Fatalf("nested result = %+v, %v", res, err)
	}
	_, endedRes, err := r.Start(context.Background(), "nested-end", mountParentState{Score: -20}, nil, graph.Options{})
	if err != nil || endedRes.Status != graph.StatusCompleted || endedRes.Final != nil {
		t.Fatalf("ended branch result = %+v, %v", endedRes, err)
	}

	// Validation errors.
	adapter := graph.SubgraphAdapter[mountParentState, mountChildState]{
		Extract: func(p mountParentState) (mountChildState, error) { return mountChildState{}, nil },
		Inject:  func(p mountParentState, _ mountChildState) (mountParentState, error) { return p, nil },
	}
	if err := graph.MountSubgraph[mountParentState, mountChildState](nil, "x", child, adapter); err == nil {
		t.Fatal("accepted nil parent")
	}
	if err := graph.MountSubgraph(parent, "", child, adapter); err == nil {
		t.Fatal("accepted empty name")
	}
	if err := graph.MountSubgraph(parent, "nilc", (*graph.Graph[mountChildState])(nil), adapter); err == nil {
		t.Fatal("accepted nil child")
	}
	if err := graph.MountSubgraph(parent, "noadapt", child, graph.SubgraphAdapter[mountParentState, mountChildState]{}); err == nil {
		t.Fatal("accepted nil adapter funcs")
	}
	if err := graph.MountSubgraph(parent, "mid", child, adapter); err == nil {
		t.Fatal("accepted duplicate vertex")
	}

	// Recursive heterogeneous cycle detection (A -> B -> A).
	a := graph.New[int]("to_b")
	b := graph.New[string]("to_a")
	intToStr := graph.SubgraphAdapter[int, string]{
		Extract: func(int) (string, error) { return "", nil },
		Inject:  func(p int, _ string) (int, error) { return p, nil },
	}
	strToInt := graph.SubgraphAdapter[string, int]{
		Extract: func(string) (int, error) { return 0, nil },
		Inject:  func(p string, _ int) (string, error) { return p, nil },
	}
	if err := graph.MountSubgraph(a, "to_b", b, intToStr); err != nil {
		t.Fatal(err)
	}
	if err := graph.MountSubgraph(b, "to_a", a, strToInt); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Compile(graph.Config[int]{DefinitionID: "cyc", Clone: graph.ValueClone[int]}); err == nil {
		t.Fatal("Compile accepted recursive heterogeneous mount cycle")
	}
	if _, err := a.ExportMermaid(); err == nil {
		t.Fatal("ExportMermaid accepted recursive heterogeneous mount cycle")
	}

	// Extract/Inject/CanMerge adapter errors follow OnError policy.
	boom := errors.New("adapter boom")
	for _, failAt := range []string{"node-extract", "node-inject", "join-extract", "can-merge-extract", "cont-extract", "cont-inject"} {
		t.Run("error/"+failAt, func(t *testing.T) {
			cg := graph.New[mountChildState]("entry")
			if err := cg.AddNode(graph.NodeSpec[mountChildState]{
				Name:    "entry",
				OnError: graph.FailExecution,
				Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
					switch failAt {
					case "join-extract", "can-merge-extract":
						return graph.FanOut(c, graph.Branch[mountChildState]{Target: "w", State: c}), nil
					case "cont-extract", "cont-inject":
						return graph.Wait(c, "k"), nil
					default:
						return graph.Return(c), nil
					}
				},
			}); err != nil {
				t.Fatal(err)
			}
			if failAt == "join-extract" || failAt == "can-merge-extract" {
				if err := cg.AddNode(graph.NodeSpec[mountChildState]{
					Name: "w", OnError: graph.FailExecution,
					Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
						return graph.CompleteBranch(c), nil
					},
				}); err != nil {
					t.Fatal(err)
				}
				js := graph.JoinSpec[mountChildState]{
					Name: "j", FanOutSource: "entry", OnError: graph.FailExecution,
					Merge: func(_ context.Context, _ graph.CallInfo, c mountChildState, _ []graph.BranchResult[mountChildState]) (mountChildState, error) {
						return c, nil
					},
				}
				if failAt == "can-merge-extract" {
					js.CanMerge = func(mountChildState, []graph.BranchResult[mountChildState]) bool { return true }
				}
				if err := cg.AddJoin(js); err != nil {
					t.Fatal(err)
				}
				_ = cg.AddEdge("entry", "w")
			}
			if failAt == "cont-extract" || failAt == "cont-inject" {
				_ = cg.AddNode(graph.NodeSpec[mountChildState]{
					Name: "done", OnError: graph.FailExecution,
					Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
						return graph.Return(c), nil
					},
				})
				_ = cg.AddEdge("entry", "done")
				_ = graph.RegisterJSONContinuation(cg, "k", func(_ context.Context, _ graph.CallInfo, c mountChildState, _ int) (graph.Transition[mountChildState], error) {
					return graph.To(c, "done"), nil
				})
			}
			pg := graph.New[mountParentState]("m")
			calls := 0
			errAdapter := graph.SubgraphAdapter[mountParentState, mountChildState]{
				Extract: func(p mountParentState) (mountChildState, error) {
					calls++
					if failAt == "node-extract" {
						return mountChildState{}, boom
					}
					if failAt == "join-extract" && calls >= 3 {
						return mountChildState{}, boom
					}
					if failAt == "can-merge-extract" && calls >= 3 {
						return mountChildState{}, boom
					}
					if failAt == "cont-extract" && calls >= 2 {
						return mountChildState{}, boom
					}
					return mountChildState{Value: p.Score}, nil
				},
				Inject: func(p mountParentState, c mountChildState) (mountParentState, error) {
					if failAt == "node-inject" {
						return p, boom
					}
					if failAt == "cont-inject" && calls >= 2 {
						return p, boom
					}
					p.Score = c.Value
					return p, nil
				},
			}
			if err := graph.MountSubgraph(pg, "m", cg, errAdapter); err != nil {
				t.Fatal(err)
			}
			rr, err := pg.Compile(graph.Config[mountParentState]{DefinitionID: "err-" + failAt, Clone: cloneMountParent})
			if err != nil {
				t.Fatal(err)
			}
			exec, out, runErr := rr.Start(context.Background(), "err-run", mountParentState{}, nil, graph.Options{MaxConcurrency: 1})
			if failAt == "cont-extract" || failAt == "cont-inject" {
				if runErr != nil || out.Status != graph.StatusWaiting {
					t.Fatalf("%s start = %+v, %v", failAt, out, runErr)
				}
				w := exec.Pending()[0]
				out, runErr = exec.Advance(context.Background(), []graph.ResumeInput{{InvocationID: w.InvocationID, CallID: w.CallID, Payload: []byte("1")}}, graph.Options{})
			}
			if !errors.Is(runErr, boom) || out.Status != graph.StatusFailed {
				t.Fatalf("%s = %+v, %v; want boom failure", failAt, out, runErr)
			}
		})
	}
}

func TestMountSubgraphPreservesNodeRetryPolicy(t *testing.T) {
	ctx := context.Background()
	transient := errors.New("boom")

	t.Run("single_mount", func(t *testing.T) {
		var attempts []int
		child := graph.New[mountChildState]("entry")
		if err := child.AddNode(graph.NodeSpec[mountChildState]{
			Name:    "entry",
			OnError: graph.FailExecution,
			Retry:   graph.RetryPolicy{MaxAttempts: 2, Initial: 5 * time.Millisecond},
			Run: func(_ context.Context, call graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
				attempts = append(attempts, call.Attempt)
				if call.Attempt == 1 {
					return graph.Transition[mountChildState]{}, transient
				}
				c.Value += 7
				return graph.Return(c), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		parent := graph.New[mountParentState]("m")
		if err := graph.MountSubgraph(parent, "m", child, graph.SubgraphAdapter[mountParentState, mountChildState]{
			Extract: func(p mountParentState) (mountChildState, error) { return mountChildState{Value: p.Score}, nil },
			Inject: func(p mountParentState, c mountChildState) (mountParentState, error) {
				p.Score = c.Value
				return p, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := parent.AddNode(graph.NodeSpec[mountParentState]{
			Name: "done",
			Run: func(_ context.Context, _ graph.CallInfo, p mountParentState) (graph.Transition[mountParentState], error) {
				return graph.EndExecution(p), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := parent.AddEdge("m", "done"); err != nil {
			t.Fatal(err)
		}
		r, err := parent.Compile(graph.Config[mountParentState]{DefinitionID: "mount-retry-1", Clone: cloneMountParent})
		if err != nil {
			t.Fatal(err)
		}
		_, res, err := r.Start(ctx, "run", mountParentState{Score: 3}, nil, graph.Options{WaitForTimers: true})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || res.Final.Score != 10 {
			t.Fatalf("single mount retry = %+v, %v", res, err)
		}
		if len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
			t.Fatalf("attempts = %v, want [1 2]", attempts)
		}
	})

	t.Run("nested_mount", func(t *testing.T) {
		var attempts []int
		gc := graph.New[mountGrandchildState]("gc")
		if err := gc.AddNode(graph.NodeSpec[mountGrandchildState]{
			Name:    "gc",
			OnError: graph.FailExecution,
			Retry:   graph.RetryPolicy{MaxAttempts: 2, Initial: 5 * time.Millisecond},
			Run: func(_ context.Context, call graph.CallInfo, g mountGrandchildState) (graph.Transition[mountGrandchildState], error) {
				attempts = append(attempts, call.Attempt)
				if call.Attempt == 1 {
					return graph.Transition[mountGrandchildState]{}, transient
				}
				return graph.Return(mountGrandchildState{Text: g.Text + "!"}), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		mid := graph.New[mountChildState]("inner")
		if err := graph.MountSubgraph(mid, "inner", gc, graph.SubgraphAdapter[mountChildState, mountGrandchildState]{
			Extract: func(c mountChildState) (mountGrandchildState, error) { return mountGrandchildState{Text: "ok"}, nil },
			Inject: func(c mountChildState, g mountGrandchildState) (mountChildState, error) {
				if g.Text == "ok!" {
					c.Value += 5
				}
				return c, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := mid.AddNode(graph.NodeSpec[mountChildState]{
			Name: "mid_done",
			Run: func(_ context.Context, _ graph.CallInfo, c mountChildState) (graph.Transition[mountChildState], error) {
				return graph.Return(c), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := mid.AddEdge("inner", "mid_done"); err != nil {
			t.Fatal(err)
		}
		root := graph.New[mountParentState]("outer")
		if err := graph.MountSubgraph(root, "outer", mid, graph.SubgraphAdapter[mountParentState, mountChildState]{
			Extract: func(p mountParentState) (mountChildState, error) { return mountChildState{Value: p.Score}, nil },
			Inject: func(p mountParentState, c mountChildState) (mountParentState, error) {
				p.Score = c.Value
				return p, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := root.AddNode(graph.NodeSpec[mountParentState]{
			Name: "done",
			Run: func(_ context.Context, _ graph.CallInfo, p mountParentState) (graph.Transition[mountParentState], error) {
				return graph.EndExecution(p), nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := root.AddEdge("outer", "done"); err != nil {
			t.Fatal(err)
		}
		r, err := root.Compile(graph.Config[mountParentState]{DefinitionID: "mount-retry-2", Clone: cloneMountParent})
		if err != nil {
			t.Fatal(err)
		}
		_, res, err := r.Start(ctx, "run", mountParentState{Score: 1}, nil, graph.Options{WaitForTimers: true})
		if err != nil || res.Status != graph.StatusCompleted || res.Final == nil || res.Final.Score != 6 {
			t.Fatalf("nested mount retry = %+v, %v", res, err)
		}
		if len(attempts) != 2 || attempts[0] != 1 || attempts[1] != 2 {
			t.Fatalf("nested attempts = %v, want [1 2]", attempts)
		}
	})
}
