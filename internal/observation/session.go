// Package observation delivers transient execution metadata independently of
// execution policy and application state.
package observation

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/afterlune/luneGraph/internal/model"
)

var nextOperationID atomic.Uint64

// Session belongs to one public Runner call. It retains only unresolved
// callback metadata; application state and payloads never enter this ledger.
type Session struct {
	observer            model.Observer
	id                  uint64
	definitionID, runID string
	mu                  sync.Mutex
	pending             []pendingCallback
	pendingIndex        map[string]int
	// Resolution is driven by the public-call goroutine, never a worker.
	// Reuse its delivery buffer without retaining delivered metadata.
	resolved []model.Event
}

func New(observer model.Observer, definitionID, runID string) *Session {
	if observer == nil {
		return nil
	}
	return &Session{observer: observer, id: nextOperationID.Add(1), definitionID: definitionID, runID: runID}
}

// Span is owned by the goroutine executing the observed operation.
type Span struct {
	session *Session
	event   model.Event
	started time.Time
}

func (s *Session) Begin(ctx context.Context, event model.Event) Span {
	event.OperationID, event.DefinitionID, event.RunID = s.id, s.definitionID, s.runID
	event.Phase, event.Time = model.PhaseStarted, time.Now()
	if executionCallback(event.Operation) {
		s.mu.Lock()
		if idx := s.findPending(event.CallID); idx >= 0 {
			s.pending[idx] = pendingCallback{callID: event.CallID, event: event, selected: event.Operation == model.OperationApply}
		} else {
			idx = len(s.pending)
			s.pending = append(s.pending, pendingCallback{callID: event.CallID, event: event, selected: event.Operation == model.OperationApply})
			if len(s.pending) > pendingIndexThreshold {
				if s.pendingIndex == nil {
					s.rebuildPendingIndex()
				} else {
					s.pendingIndex[event.CallID] = idx
				}
			}
		}
		s.mu.Unlock()
	}
	s.deliver(ctx, event)
	return Span{session: s, event: event, started: time.Now()}
}

func (span Span) End(ctx context.Context, result model.Event) {
	event := span.event
	event.Phase, event.Time = model.PhaseFinished, time.Now()
	event.Duration = event.Time.Sub(span.started)
	event.Status, event.Action, event.Revision, event.Err = result.Status, result.Action, result.Revision, result.Err
	if executionCallback(event.Operation) {
		span.session.mu.Lock()
		if idx := span.session.findPending(event.CallID); idx >= 0 {
			span.session.pending[idx].event.Action = event.Action
		}
		span.session.mu.Unlock()
	}
	span.session.deliver(ctx, event)
}

// Emit delivers a transient progress event from a running callback without
// touching the pending callback resolution ledger.
func (s *Session) Emit(ctx context.Context, call model.CallInfo, kind string, payload any) {
	if s == nil {
		return
	}
	s.deliver(ctx, model.Event{
		OperationID:   s.id,
		DefinitionID:  s.definitionID,
		RunID:         s.runID,
		Operation:     model.OperationEmit,
		Phase:         model.PhaseFinished,
		Time:          time.Now(),
		InvocationID:  call.InvocationID,
		CallID:        call.CallID,
		Node:          call.Node,
		StreamKind:    kind,
		StreamPayload: payload,
	})
}

func (s *Session) deliver(ctx context.Context, event model.Event) {
	defer func() { _ = recover() }()
	s.observer.Observe(ctx, event)
}
