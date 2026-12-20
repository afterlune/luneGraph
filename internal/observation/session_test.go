package observation

import (
	"context"
	"fmt"
	"testing"

	"github.com/afterlune/luneGraph/internal/model"
)

func TestDisabledSessionHasNoAllocationsOrIDs(t *testing.T) {
	before := nextOperationID.Load()
	if allocs := testing.AllocsPerRun(100, func() {
		session := New(nil, "machine", "run")
		if session != nil || WrapStore[int](nil, session) != nil {
			t.Fatal("disabled observation created a wrapper")
		}
	}); allocs != 0 {
		t.Fatalf("allocations = %v", allocs)
	}
	if nextOperationID.Load() != before {
		t.Fatal("disabled observation allocated an ID")
	}
}

func TestSpanTimingExcludesStartDelivery(t *testing.T) {
	var start, end model.Event
	observer := model.ObserverFunc(func(_ context.Context, e model.Event) {
		if e.Phase == model.PhaseStarted {
			start = e
		} else {
			end = e
		}
	})
	ctx := context.Background()
	span := New(observer, "machine", "run").Begin(ctx, model.Event{Operation: model.OperationNode})
	span.End(ctx, model.Event{})
	if span.started.Before(start.Time) || end.Time.Before(span.started) || end.Duration != end.Time.Sub(span.started) {
		t.Fatal("duration included start delivery")
	}
}

func TestPendingIndexTransitionsAndFIFOOrdering(t *testing.T) {
	var resolved []string
	obs := model.ObserverFunc(func(_ context.Context, e model.Event) {
		if e.Phase == model.PhaseResolved {
			resolved = append(resolved, e.CallID)
		}
	})
	ctx := context.Background()
	s := New(obs, "def", "run")
	const count = 16
	spans := make([]Span, count)
	for i := range count {
		id := fmt.Sprintf("c%d", i+1)
		spans[i] = s.Begin(ctx, model.Event{Operation: model.OperationNode, CallID: id})
	}
	if s.pendingIndex == nil || len(s.pendingIndex) != count {
		t.Fatalf("pendingIndex len = %d, want %d", len(s.pendingIndex), count)
	}
	// Duplicate Begin updates existing entry in place via index.
	s.Begin(ctx, model.Event{Operation: model.OperationNode, CallID: "c5"})
	if len(s.pending) != count {
		t.Fatalf("duplicate Begin changed pending len to %d", len(s.pending))
	}
	for i := range count {
		spans[i].End(ctx, model.Event{Action: model.ActionContinue})
	}
	// Resolve most entries selectively, crossing below teardown threshold.
	for i := range count - 2 {
		s.SelectCallback(fmt.Sprintf("c%d", i+1))
		s.ResolveSelected(ctx, model.OutcomeCommitted, uint64(i+2), nil)
	}
	if s.pendingIndex != nil {
		t.Fatalf("expected pendingIndex to drop at len=%d", len(s.pending))
	}
	if len(s.pending) != 2 {
		t.Fatalf("remaining pending = %d, want 2", len(s.pending))
	}
	s.DiscardPending(ctx, nil)
	if len(resolved) != count {
		t.Fatalf("resolved count = %d, want %d", len(resolved), count)
	}
	for i := range count {
		want := fmt.Sprintf("c%d", i+1)
		if resolved[i] != want {
			t.Fatalf("resolved[%d] = %q, want %q", i, resolved[i], want)
		}
	}
}
