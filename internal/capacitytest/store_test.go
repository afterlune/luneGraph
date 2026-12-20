package capacitytest

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	graph "github.com/afterlune/luneGraph"
	"github.com/afterlune/luneGraph/checkpoint"
	"github.com/afterlune/luneGraph/checkpoint/memory"
	"github.com/afterlune/luneGraph/internal/filestore"
)

func openStore(t testing.TB, kind string) graph.Store[state] {
	t.Helper()
	switch kind {
	case "none":
		return nil
	case "memory":
		s, err := memory.New[state](clone)
		if err != nil {
			t.Fatal(err)
		}
		return s
	case "file":
		s, err := filestore.Open(context.Background(), filepath.Join(t.TempDir(), "runs.store"), checkpoint.JSON[state]{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return s
	default:
		t.Fatalf("unknown Store %q", kind)
		return nil
	}
}

// Persisted slots retain only bookkeeping, not a second copy of user state.
type slot struct {
	id            string
	waitingCallID string
	round         int
	revision      uint64
	checkpoint    graph.Checkpoint[state] // used only without a Store
}

func population(t testing.TB, r *graph.Runner[state], store graph.Store[state], count int) []slot {
	t.Helper()
	slots := make([]slot, count)
	for i := range slots {
		id := fmt.Sprintf("run-%d", i)
		outExecution, out, err := r.Start(context.Background(), id, initial(id), store, graph.Options{})
		if err != nil || out.Status != graph.StatusWaiting || out.Header.Steps != 1 {
			t.Fatalf("seed %s = %+v, %v", id, out, err)
		}
		slots[i] = slot{id: id, round: 1, revision: out.Header.Revision, waitingCallID: outExecution.Pending()[0].CallID}
		if store == nil {
			slots[i].checkpoint = mustCheckpoint(outExecution)
		}
	}
	return slots
}

func advance(ctx context.Context, r *graph.Runner[state], store graph.Store[state], s *slot) error {
	input := []graph.ResumeInput{{InvocationID: "i1", CallID: s.waitingCallID, Payload: []byte("1")}}
	opts := graph.Options{MaxSteps: 2, MaxConcurrency: 1}
	optsStore := store

	var out graph.Result[state]
	var outExecution *graph.Execution[state]
	var err error
	if store == nil {
		outExecution, out, err = r.Resume(ctx, s.checkpoint, input, optsStore, opts)
	} else {
		outExecution, out, err = r.Recover(ctx, s.id, input, optsStore, opts)
	}
	if err != nil {
		return err
	}
	position := mustCheckpoint(outExecution)
	value, stateErr := rootState(position)
	if stateErr != nil {
		return stateErr
	}
	if out.Status != graph.StatusWaiting || value.Owner != s.id || value.Round != s.round+1 || value.Total != value.Round || value.Values["sum"] != value.Round || value.Values["inputs"] != value.Round-1 || out.Header.Revision != s.revision+2 || out.Header.Steps != uint64(value.Round) {
		return fmt.Errorf("advance %s mixed state or counters: %+v", s.id, out)
	}
	s.round, s.revision = value.Round, out.Header.Revision
	s.waitingCallID = position.Invocations[0].CallID
	if store == nil {
		s.checkpoint = position
	}
	return nil
}

func verifyPopulation(t testing.TB, store graph.Store[state], slots []slot) {
	t.Helper()
	for _, s := range slots {
		cp := s.checkpoint
		if store != nil {
			var err error
			cp, err = store.Load(context.Background(), s.id)
			if err != nil {
				t.Fatal(err)
			}
		}
		value, err := rootState(cp)
		if err != nil || value.Owner != s.id || value.Round != s.round || cp.Revision != s.revision || cp.Completed || len(cp.Invocations) != 1 || cp.Invocations[0].Status != graph.InvocationWaiting {
			t.Fatalf("stored %s = %+v, %v", s.id, cp, err)
		}
	}
}
