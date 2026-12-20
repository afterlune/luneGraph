package executor

import (
	"fmt"
	"math"
	"time"

	"github.com/afterlune/luneGraph/internal/model"
)

type commitCandidate[S any] struct {
	Change      Change[S]
	TerminalErr error
}

// resultChange builds an isolated candidate containing only touched topology.
func (r *Runner[S]) resultChange(l *live[S], out workResult[S], maxInvocations int) (commitCandidate[S], error) {
	id := out.ref.id
	scope := FailInvocation
	node := ""
	var retry RetryPolicy
	if out.ref.isJoin {
		lg, _, _ := l.group(id, out.ref.slot)
		g := lg.group
		id = g.ParentID
		node = g.JoinNode
		if lg.join != nil {
			scope = lg.join.Spec.OnError
			retry = lg.join.Spec.Retry
		} else if node != "" {
			if j := r.join(node); j != nil {
				scope = j.Spec.OnError
				retry = j.Spec.Retry
			}
		}
	} else {
		inv, _, _ := l.invocation(id, out.ref.slot)
		if inv != nil {
			node = inv.Node
		}
		if out.node != nil && out.node.Spec.Name == node {
			scope = out.node.Spec.OnError
			retry = out.node.Spec.Retry
		} else if n := r.node(node); n != nil {
			scope = n.Spec.OnError
			retry = n.Spec.Retry
		}
	}
	// Schedule a durable retry backoff before invoking failure policy when eligible.
	if out.err != nil && retry.MaxAttempts > 1 {
		retryable, filterPanic := isRetryable(retry, node, id, out.err)
		if filterPanic != nil {
			out.err = filterPanic
		} else if retryable {
			if out.ref.isJoin {
				if lg, _, ok := l.group(out.ref.id, out.ref.slot); ok && lg.group.Attempt < retry.MaxAttempts-1 {
					if l.header.NextID == math.MaxUint64 {
						return commitCandidate[S]{}, ErrExecutionLimit
					}
					h := l.header.Clone()
					g := lg.group
					g.Attempt++
					g.CallID = model.AllocID(&h.NextID, "c")
					g.WakeAt = time.Now().UTC().Add(retryDelay(retry, g.Attempt))
					return commitCandidate[S]{Change: Change[S]{Header: h, UpsertGroups: []ActivationGroup{g}}}, nil
				}
			} else {
				if inv, _, ok := l.invocation(out.ref.id, out.ref.slot); ok && inv.Status != InvocationWaiting && inv.Attempt < retry.MaxAttempts-1 {
					if l.header.NextID == math.MaxUint64 {
						return commitCandidate[S]{}, ErrExecutionLimit
					}
					h := l.header.Clone()
					updated := *inv
					updated.Attempt++
					updated.CallID = model.AllocID(&h.NextID, "c")
					updated.Status = InvocationSleeping
					updated.WakeAt = time.Now().UTC().Add(retryDelay(retry, updated.Attempt))
					updated.Continuation = ""
					return commitCandidate[S]{Change: Change[S]{Header: h, UpsertInvocations: []Invocation[S]{updated}}}, nil
				}
			}
		}
	}
	// Caller applies its per-invocation override before invoking this method.
	if l.failureOverride != nil {
		scope = *l.failureOverride
	}
	joinGroupID := ""
	if out.ref.isJoin {
		joinGroupID = out.ref.id
	}
	before, after := l.workspace.prepare(l, id, out.err != nil && scope == FailGroup, joinGroupID)
	index := newInvocationIndex(after)
	var terminalErr error
	if out.ref.isJoin {
		g, _ := l.getGroup(out.ref.id)
		remove := make(map[string]bool, len(g.Branches))
		for _, branch := range g.Branches {
			remove[branch.InvocationID] = true
		}
		removeInvocations(&index, &after, remove)
		kept := after.Groups[:0]
		for _, group := range after.Groups {
			if group.ID != g.ID {
				kept = append(kept, group)
			}
		}
		clear(after.Groups[len(kept):])
		after.Groups = kept
		_, parent := indexedInvocation(&index, &after, id)
		parent.ChildGroupID = ""
		if out.err != nil {
			terminalErr = r.recordFailure(&after, &index, id, node, scope, out.err)
		} else if g.JoinNode == "" {
			parent.Status = InvocationEnded
			parent.CallID = ""
			parent.WakeAt = time.Time{}
			parent.Attempt = 0
		} else {
			parent.State = out.state
			next := ""
			if j := r.join(g.JoinNode); j != nil {
				next = j.NextEdge.Target
			}
			if next == "" {
				parent.Status = InvocationEnded
				parent.CallID = ""
				parent.WakeAt = time.Time{}
				parent.Attempt = 0
			} else if err := r.setTarget(&after, parent, next); err != nil {
				return commitCandidate[S]{}, &TransitionError{InvocationID: id, Node: node, Cause: err}
			}
		}
	} else {
		after.Steps++
		if out.err != nil {
			terminalErr = r.recordFailure(&after, &index, id, node, scope, out.err)
		} else {
			if err := r.applyTransition(&after, &index, id, out.transition, invocationBudget{retained: l.invocationCount(), maximum: maxInvocations}); err != nil {
				return commitCandidate[S]{}, err
			}
			if !after.Completed {
				_, inv := indexedInvocation(&index, &after, id)
				if err := clearEntryTimeout(&after, inv); err != nil {
					return commitCandidate[S]{}, err
				}
			}
		}
	}
	if terminalErr != nil && after.Failure == nil {
		return commitCandidate[S]{}, fmt.Errorf("record failure: %w", terminalErr)
	}
	return commitCandidate[S]{Change: l.workspace.change(before, after), TerminalErr: terminalErr}, nil
}
