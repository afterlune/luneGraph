package observation

import (
	"context"
	"time"

	"github.com/afterlune/luneGraph/internal/model"
)

const (
	pendingIndexThreshold = 8
	pendingIndexDrop      = 2
)

type pendingCallback struct {
	callID   string
	event    model.Event
	selected bool
}

func (s *Session) findPending(callID string) int {
	if s.pendingIndex != nil {
		if idx, ok := s.pendingIndex[callID]; ok {
			return idx
		}
		return -1
	}
	for i := range s.pending {
		if s.pending[i].callID == callID {
			return i
		}
	}
	return -1
}

func (s *Session) rebuildPendingIndex() {
	if len(s.pending) <= pendingIndexDrop {
		s.pendingIndex = nil
		return
	}
	if s.pendingIndex == nil {
		s.pendingIndex = make(map[string]int, len(s.pending))
	} else {
		clear(s.pendingIndex)
	}
	for i := range s.pending {
		s.pendingIndex[s.pending[i].callID] = i
	}
}

func executionCallback(op model.EventOperation) bool {
	return op == model.OperationNode || op == model.OperationJoin || op == model.OperationApply
}

// ResolveSelected resolves the selected independent callback. Revision zero preserves
// each callback's base revision when commit was not entered.
func (s *Session) ResolveSelected(ctx context.Context, outcome model.CallbackOutcome, revision uint64, err error) {
	s.resolve(ctx, false, outcome, revision, err)
}

// DiscardPending runs only after workers drain and before public completion.
func (s *Session) DiscardPending(ctx context.Context, err error) {
	s.resolve(ctx, true, model.OutcomeDiscarded, 0, err)
}

func (s *Session) resolve(ctx context.Context, all bool, outcome model.CallbackOutcome, revision uint64, err error) {
	if s == nil {
		return
	}
	// Delivery must not hold the ledger lock: observers are application code.
	s.mu.Lock()
	events := s.resolved[:0]
	n := 0
	for i := range s.pending {
		p := s.pending[i]
		if !all && !p.selected {
			s.pending[n] = p
			n++
			continue
		}
		event := p.event
		event.Phase, event.Outcome, event.Err = model.PhaseResolved, outcome, err
		if revision != 0 {
			event.Revision = revision
		}
		event.Time = time.Now()
		events = append(events, event)
	}
	clear(s.pending[n:])
	s.pending = s.pending[:n]
	if s.pendingIndex != nil {
		s.rebuildPendingIndex()
	}
	s.mu.Unlock()
	for _, event := range events {
		s.deliver(ctx, event)
	}
	clear(events)
	s.resolved = events[:0]
}

// SelectCallback attaches exactly one independently committed callback.
func (s *Session) SelectCallback(callID string) {
	if s == nil || callID == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if idx := s.findPending(callID); idx >= 0 {
		s.pending[idx].selected = true
	}
}
func (s *Session) DiscardCallback(ctx context.Context, callID string) {
	if s == nil || callID == "" {
		return
	}
	s.SelectCallback(callID)
	s.ResolveSelected(ctx, model.OutcomeDiscarded, 0, nil)
}
