package executor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/afterlune/luneGraph/internal/model"
	"github.com/afterlune/luneGraph/internal/observation"
)

type commitResultOutcome struct {
	CommitErr   error
	TerminalErr error
}

// commitResult builds and submits one scheduler outcome. Candidate errors never
// reach Store; terminal callback errors are returned only after a successful commit.
func (r *Runner[S]) commitResult(ctx context.Context, l *live[S], out workResult[S], maxInvocations int, cursor uint64, store Store[S], obs *observation.Session, prepared map[string]workerTask[S]) commitResultOutcome {
	if ok, touchedGroupID, commitErr := r.tryCommitFast(ctx, l, out, maxInvocations, cursor, store, obs); ok {
		if commitErr != nil {
			return commitResultOutcome{CommitErr: commitErr}
		}
		if touchedGroupID != "" && len(prepared) > 0 {
			delete(prepared, touchedGroupID)
		}
		return commitResultOutcome{}
	}
	candidate, err := r.resultChange(l, out, maxInvocations)
	if err != nil {
		return commitResultOutcome{CommitErr: err}
	}
	c := candidate.Change
	c.Header.ScheduleCursor = cursor
	if err := r.submit(ctx, l, c, store, obs); err != nil {
		return commitResultOutcome{CommitErr: err}
	}
	if len(prepared) > 0 {
		for _, v := range c.UpsertInvocations {
			if v.GroupID != "" {
				delete(prepared, v.GroupID)
			}
		}
	}
	return commitResultOutcome{TerminalErr: candidate.TerminalErr}
}

func cloneGroupWithTimeoutCleared[S any](lg *liveGroup[S], branchIndex int) (ActivationGroup, bool) {
	if lg != nil && branchIndex >= 0 && branchIndex < len(lg.group.Branches) && lg.group.Branches[branchIndex].EntryTimeout != 0 {
		g := lg.group
		g.Branches = slices.Clone(lg.group.Branches)
		g.Branches[branchIndex].EntryTimeout = 0
		return g, true
	}
	return ActivationGroup{}, false
}

func (r *Runner[S]) tryCommitFast(ctx context.Context, l *live[S], out workResult[S], maxInvocations int, cursor uint64, store Store[S], obs *observation.Session) (bool, string, error) {
	if out.err != nil || ctx.Err() != nil || l.header.Revision == math.MaxUint64 {
		return false, "", nil
	}
	if out.ref.isJoin {
		return r.tryCommitFastJoin(ctx, l, out, cursor, store, obs)
	}
	inv, slot, ok := l.invocation(out.ref.id, out.ref.slot)
	if !ok {
		return false, "", nil
	}
	var lg *liveGroup[S]
	if inv.GroupID != "" {
		var gOk bool
		lg, _, gOk = l.group(inv.GroupID, -1)
		if !gOk || inv.BranchIndex < 0 || inv.BranchIndex >= len(lg.group.Branches) || lg.group.Branches[inv.BranchIndex].InvocationID != inv.ID {
			return false, "", nil
		}
	}
	source := inv.Node
	n := out.node
	if n == nil || n.Spec.Name != source {
		n = r.node(source)
	}
	tr := model.ReadTransition(out.transition)
	switch tr.Action {
	case ActionContinue:
		if len(tr.Targets) > 0 {
			return false, "", nil
		}
		edge, err := r.resolveEdge(n, source, tr.Target)
		if err != nil {
			return false, "", nil
		}
		return r.commitFastEdge(ctx, l, inv, slot, lg, tr.State, edge, cursor, store, obs)
	case ActionEndExecution:
		if store != nil {
			final := tr.State
			h := l.header.Clone()
			h.Revision = l.header.Revision + 1
			h.Steps = l.header.Steps + 1
			h.ScheduleCursor = cursor
			h.Completed = true
			c := Change[S]{
				Header: h,
				Final:  &final,
			}
			if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
				return true, "", err
			}
		}
		l.finalVal = tr.State
		l.header.Revision++
		l.header.Steps++
		l.header.ScheduleCursor = cursor
		l.final = &l.finalVal
		l.header.Completed = true
		l.clearActive()
		obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
		return true, "", nil
	case ActionCompleteBranch:
		if lg == nil || lg.group.JoinNode == "" {
			return false, "", nil
		}
		updatedGroup, hasTimeoutUpdate := cloneGroupWithTimeoutCleared(lg, inv.BranchIndex)
		updatedInv := *inv
		updatedInv.State = tr.State
		updatedInv.Status = InvocationJoined
		updatedInv.CallID = ""
		updatedInv.Node = lg.group.JoinNode
		updatedInv.Continuation = ""
		updatedInv.WakeAt = time.Time{}
		updatedInv.Attempt = 0

		if store != nil {
			h := l.header.Clone()
			h.Revision = l.header.Revision + 1
			h.Steps = l.header.Steps + 1
			h.ScheduleCursor = cursor
			c := Change[S]{
				Header:            h,
				UpsertInvocations: []Invocation[S]{updatedInv},
			}
			if hasTimeoutUpdate {
				c.UpsertGroups = []ActivationGroup{updatedGroup}
			}
			if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
				return true, "", err
			}
		}

		if hasTimeoutUpdate {
			lg.group = updatedGroup
		}
		oldStatus := inv.Status
		*inv = updatedInv
		l.readyNodes -= b2i(oldStatus == InvocationReady)
		l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
		if !oldStatus.Resolved() {
			lg.remaining--
		}
		if oldStatus != InvocationJoined {
			lg.joinedCount++
		}
		groupID := inv.GroupID
		l.enqueueJoinIfReady(groupID)
		l.header.Revision++
		l.header.Steps++
		l.header.ScheduleCursor = cursor
		obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
		return true, groupID, nil
	case ActionEndBranch:
		return r.commitFastEndBranch(ctx, l, inv, lg, tr.State, false, cursor, store, obs)
	case ActionReturn:
		if n == nil || !n.Mounted {
			return false, "", nil
		}
		if n.ReturnEdge.Target == "" {
			return r.commitFastEndBranch(ctx, l, inv, lg, tr.State, true, cursor, store, obs)
		}
		edge := n.ReturnEdge
		return r.commitFastEdge(ctx, l, inv, slot, lg, tr.State, edge, cursor, store, obs)
	case ActionWait:
		if r.validateWait(tr.Continuation, l.header.NextID) != nil {
			return false, "", nil
		}

		updatedGroup, hasTimeoutUpdate := cloneGroupWithTimeoutCleared(lg, inv.BranchIndex)
		nextID := l.header.NextID
		callID := model.AllocID(&nextID, "c")

		updatedInv := *inv
		setWaiting(&updatedInv, tr.State, callID, tr.Continuation)

		if store != nil {
			h := l.header.Clone()
			h.Revision = l.header.Revision + 1
			h.Steps = l.header.Steps + 1
			h.NextID = nextID
			h.ScheduleCursor = cursor
			c := Change[S]{
				Header:            h,
				UpsertInvocations: []Invocation[S]{updatedInv},
			}
			if hasTimeoutUpdate {
				c.UpsertGroups = []ActivationGroup{updatedGroup}
			}
			if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
				return true, "", err
			}
		}

		if hasTimeoutUpdate {
			lg.group = updatedGroup
		}
		oldStatus := inv.Status
		*inv = updatedInv
		l.header.NextID = nextID
		l.readyNodes -= b2i(oldStatus == InvocationReady)
		l.waitingInvocations += b2i(oldStatus != InvocationWaiting)
		l.header.Revision++
		l.header.Steps++
		l.header.ScheduleCursor = cursor
		obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
		return true, inv.GroupID, nil
	case ActionFanOut:
		return r.tryCommitFastFanOut(ctx, l, inv, lg, n, source, tr.State, tr.Branches, maxInvocations, cursor, store, obs)
	default:
		return false, "", nil
	}
}

func (r *Runner[S]) commitFastEdge(ctx context.Context, l *live[S], inv *Invocation[S], slot int, lg *liveGroup[S], state S, edge CompiledEdge[S], cursor uint64, store Store[S], obs *observation.Session) (bool, string, error) {
	updatedGroup, hasTimeoutUpdate := cloneGroupWithTimeoutCleared(lg, inv.BranchIndex)
	if edge.Join != nil {
		if lg == nil || lg.group.JoinNode != edge.Target {
			return false, "", nil
		}

		updatedInv := *inv
		updatedInv.State = state
		updatedInv.Continuation = ""
		updatedInv.WakeAt = time.Time{}
		updatedInv.Attempt = 0
		updatedInv.Status = InvocationJoined
		updatedInv.CallID = ""
		updatedInv.Node = edge.Target

		if store != nil {
			h := l.header.Clone()
			h.Revision = l.header.Revision + 1
			h.Steps = l.header.Steps + 1
			h.ScheduleCursor = cursor
			c := Change[S]{
				Header:            h,
				UpsertInvocations: []Invocation[S]{updatedInv},
			}
			if hasTimeoutUpdate {
				c.UpsertGroups = []ActivationGroup{updatedGroup}
			}
			if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
				return true, "", err
			}
		}

		if hasTimeoutUpdate {
			lg.group = updatedGroup
		}
		oldStatus := inv.Status
		*inv = updatedInv
		l.readyNodes -= b2i(oldStatus == InvocationReady)
		l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
		if !oldStatus.Resolved() {
			lg.remaining--
		}
		if oldStatus != InvocationJoined {
			lg.joinedCount++
		}
		groupID := inv.GroupID
		l.enqueueJoinIfReady(groupID)
		l.header.Revision++
		l.header.Steps++
		l.header.ScheduleCursor = cursor
		obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
		return true, groupID, nil
	}
	if edge.Node == nil || l.header.NextID == math.MaxUint64 {
		return false, "", nil
	}

	nextID := l.header.NextID
	callID := model.AllocID(&nextID, "c")

	updatedInv := *inv
	updatedInv.State = state
	updatedInv.Continuation = ""
	updatedInv.WakeAt = time.Time{}
	updatedInv.Attempt = 0
	updatedInv.Status = InvocationReady
	updatedInv.CallID = callID
	updatedInv.Node = edge.Target

	if store != nil {
		h := l.header.Clone()
		h.Revision = l.header.Revision + 1
		h.Steps = l.header.Steps + 1
		h.NextID = nextID
		h.ScheduleCursor = cursor
		c := Change[S]{
			Header:            h,
			UpsertInvocations: []Invocation[S]{updatedInv},
		}
		if hasTimeoutUpdate {
			c.UpsertGroups = []ActivationGroup{updatedGroup}
		}
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return true, "", err
		}
	}

	if hasTimeoutUpdate {
		lg.group = updatedGroup
	}
	oldStatus := inv.Status
	*inv = updatedInv
	l.header.NextID = nextID
	l.readyNodes += b2i(oldStatus != InvocationReady)
	l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
	l.nodeQueue.push(taskRef{id: inv.ID, slot: slot, isJoin: false})
	l.header.Revision++
	l.header.Steps++
	l.header.ScheduleCursor = cursor
	obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
	return true, inv.GroupID, nil
}

func (r *Runner[S]) commitFastEndBranch(ctx context.Context, l *live[S], inv *Invocation[S], lg *liveGroup[S], state S, updateState bool, cursor uint64, store Store[S], obs *observation.Session) (bool, string, error) {
	isCompleted := len(l.groups) == 0

	updatedGroup, hasTimeoutUpdate := cloneGroupWithTimeoutCleared(lg, inv.BranchIndex)
	updatedInv := *inv
	if updateState {
		updatedInv.State = state
	}
	updatedInv.Status = InvocationEnded
	updatedInv.CallID = ""
	updatedInv.Continuation = ""
	updatedInv.WakeAt = time.Time{}
	updatedInv.Attempt = 0

	if store != nil {
		h := l.header.Clone()
		h.Revision = l.header.Revision + 1
		h.Steps = l.header.Steps + 1
		h.ScheduleCursor = cursor
		if isCompleted {
			h.Completed = true
		}
		c := Change[S]{
			Header: h,
		}
		if !isCompleted {
			c.UpsertInvocations = []Invocation[S]{updatedInv}
			if hasTimeoutUpdate {
				c.UpsertGroups = []ActivationGroup{updatedGroup}
			}
		}
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return true, "", err
		}
	}

	if hasTimeoutUpdate {
		lg.group = updatedGroup
	}
	oldStatus := inv.Status
	*inv = updatedInv
	l.readyNodes -= b2i(oldStatus == InvocationReady)
	l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
	groupID := inv.GroupID
	if lg != nil {
		if !oldStatus.Resolved() {
			lg.remaining--
		} else if oldStatus == InvocationJoined {
			lg.joinedCount--
		}
		l.enqueueJoinIfReady(groupID)
	}
	l.header.Revision++
	l.header.Steps++
	l.header.ScheduleCursor = cursor
	if isCompleted {
		l.header.Completed = true
		l.clearActive()
	}
	obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
	return true, groupID, nil
}

func (r *Runner[S]) tryCommitFastFanOut(ctx context.Context, l *live[S], parent *Invocation[S], parentGroup *liveGroup[S], sourceNode *CompiledNode[S], source string, parentState S, branches []Branch[S], maxInvocations int, cursor uint64, store Store[S], obs *observation.Session) (bool, string, error) {
	budget := invocationBudget{retained: l.invocationCount(), maximum: maxInvocations}
	compiledJoin, err := r.validateFanOut(sourceNode, source, branches, budget, l.header.NextID)
	if err != nil {
		return false, "", nil
	}
	if compiledJoin == nil && len(branches) == 0 {
		return r.commitFastEndBranch(ctx, l, parent, parentGroup, parentState, true, cursor, store, obs)
	}
	clonedStates := make([]S, len(branches))
	for i, branch := range branches {
		state, err := r.cloneState(branch.State, parent.ID)
		if err != nil {
			return true, "", fmt.Errorf("clone FanOut branch %d: %w", i, err)
		}
		clonedStates[i] = state
	}
	updatedParentGroup, hasTimeoutUpdate := cloneGroupWithTimeoutCleared(parentGroup, parent.BranchIndex)
	nextID := l.header.NextID
	groupID := model.AllocID(&nextID, "g")
	var joinNode, groupCallID string
	if compiledJoin != nil {
		joinNode = compiledJoin.Spec.Name
		groupCallID = model.AllocID(&nextID, "c")
	}
	actBranches := make([]ActivationBranch, len(branches))
	children := make([]Invocation[S], len(branches))

	parentID := parent.ID
	touchedGroupID := parent.GroupID
	updatedParent := *parent
	updatedParent.State = parentState
	updatedParent.Status = InvocationGroup
	updatedParent.CallID = ""
	updatedParent.ChildGroupID = groupID
	updatedParent.Continuation = ""
	updatedParent.WakeAt = time.Time{}
	updatedParent.Attempt = 0

	for branchIndex, branch := range branches {
		childID := model.AllocID(&nextID, "i")
		callID := model.AllocID(&nextID, "c")
		actBranches[branchIndex] = ActivationBranch{
			InvocationID: childID,
			Target:       branch.Target,
			EntryTimeout: branch.EntryTimeout,
		}
		children[branchIndex] = Invocation[S]{
			ID:          childID,
			CallID:      callID,
			Node:        branch.Target,
			State:       clonedStates[branchIndex],
			Status:      InvocationReady,
			GroupID:     groupID,
			BranchIndex: branchIndex,
		}
	}
	newGroup := ActivationGroup{
		ID:       groupID,
		CallID:   groupCallID,
		Source:   source,
		ParentID: parentID,
		JoinNode: joinNode,
		Branches: actBranches,
	}

	if store != nil {
		h := l.header.Clone()
		h.Revision = l.header.Revision + 1
		h.Steps = l.header.Steps + 1
		h.NextID = nextID
		h.ScheduleCursor = cursor
		upserts := make([]Invocation[S], 1+len(children))
		upserts[0] = updatedParent
		copy(upserts[1:], children)
		var upsertGroups []ActivationGroup
		if hasTimeoutUpdate {
			upsertGroups = []ActivationGroup{updatedParentGroup, newGroup}
		} else {
			upsertGroups = []ActivationGroup{newGroup}
		}
		c := Change[S]{
			Header:            h,
			UpsertInvocations: upserts,
			UpsertGroups:      upsertGroups,
		}
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return true, "", err
		}
	}

	if hasTimeoutUpdate {
		parentGroup.group = updatedParentGroup
	}
	oldStatus := parent.Status
	*parent = updatedParent
	l.readyNodes -= b2i(oldStatus == InvocationReady)
	l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
	for _, child := range children {
		childSlot := l.putNewInvocation(child)
		l.readyNodes++
		l.nodeQueue.push(taskRef{id: child.ID, slot: childSlot, isJoin: false})
	}
	gSlot := l.putGroup(liveGroup[S]{
		group:     newGroup,
		remaining: len(branches),
		join:      compiledJoin,
	})
	if l.joinEligible(&l.groups[gSlot]) {
		l.groups[gSlot].joinEnqueued = true
		l.joinQueue.push(taskRef{id: groupID, slot: gSlot, isJoin: true})
	}
	l.header.NextID = nextID
	l.header.Revision++
	l.header.Steps++
	l.header.ScheduleCursor = cursor
	obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
	return true, touchedGroupID, nil
}

func (r *Runner[S]) tryCommitFastJoin(ctx context.Context, l *live[S], out workResult[S], cursor uint64, store Store[S], obs *observation.Session) (bool, string, error) {
	lg, _, ok := l.group(out.ref.id, out.ref.slot)
	if !ok {
		return false, "", nil
	}
	for _, branch := range lg.group.Branches {
		child, _, exists := l.invocation(branch.InvocationID, -1)
		if !exists || child.ChildGroupID != "" {
			return false, "", nil
		}
	}
	parent, _, pOk := l.invocation(lg.group.ParentID, -1)
	if !pOk {
		return false, "", nil
	}
	var nextEdge CompiledEdge[S]
	if lg.group.JoinNode != "" {
		j := lg.join
		if j == nil {
			j = r.join(lg.group.JoinNode)
		}
		if j == nil {
			return false, "", nil
		}
		nextEdge = j.NextEdge
		if nextEdge.Target != "" {
			if nextEdge.Join != nil {
				if parent.GroupID == "" {
					return false, "", nil
				}
				pg, _, pgOk := l.group(parent.GroupID, -1)
				if !pgOk || pg.group.JoinNode != nextEdge.Target {
					return false, "", nil
				}
			} else if nextEdge.Node == nil || l.header.NextID == math.MaxUint64 {
				return false, "", nil
			}
		}
	}
	parentID := lg.group.ParentID
	groupID := lg.group.ID
	joinNode := lg.group.JoinNode
	nextID := l.header.NextID
	updatedParent := *parent
	updatedParent.ChildGroupID = ""
	updatedParent.WakeAt = time.Time{}
	updatedParent.Attempt = 0
	if joinNode == "" {
		updatedParent.Status = InvocationEnded
		updatedParent.CallID = ""
	} else {
		updatedParent.State = out.state
		if nextEdge.Target == "" {
			updatedParent.Status = InvocationEnded
			updatedParent.CallID = ""
		} else if nextEdge.Join != nil {
			updatedParent.Status = InvocationJoined
			updatedParent.CallID = ""
			updatedParent.Node = nextEdge.Target
		} else {
			updatedParent.Status = InvocationReady
			updatedParent.CallID = model.AllocID(&nextID, "c")
			updatedParent.Node = nextEdge.Target
		}
	}

	remainingInvocations := len(l.invocations) - len(lg.group.Branches)
	willComplete := len(l.groups) == 1 && (remainingInvocations == 0 || (remainingInvocations == 1 && updatedParent.Status.Resolved()))

	if store != nil {
		h := l.header.Clone()
		h.Revision = l.header.Revision + 1
		h.NextID = nextID
		h.ScheduleCursor = cursor
		h.Completed = willComplete
		c := Change[S]{
			Header:       h,
			DeleteGroups: []string{groupID},
		}
		if !willComplete {
			c.UpsertInvocations = []Invocation[S]{updatedParent}
			if len(lg.group.Branches) > 0 {
				delInvs := make([]string, len(lg.group.Branches))
				for i, branch := range lg.group.Branches {
					delInvs[i] = branch.InvocationID
				}
				c.DeleteInvocations = delInvs
			}
		}
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return true, "", err
		}
	}

	for _, branch := range lg.group.Branches {
		if child, _, exists := l.invocation(branch.InvocationID, -1); exists {
			l.readyNodes -= b2i(child.Status == InvocationReady)
			l.waitingInvocations -= b2i(child.Status == InvocationWaiting)
			l.deleteInvocation(branch.InvocationID)
		}
	}
	l.deleteGroup(groupID)
	parent, parentSlot, _ := l.invocation(parentID, -1)
	*parent = updatedParent
	touchedGroupID := parent.GroupID
	if parent.Status == InvocationReady {
		l.readyNodes++
		l.nodeQueue.push(taskRef{id: parent.ID, slot: parentSlot, isJoin: false})
	}
	if parent.Status.Resolved() && parent.GroupID != "" {
		if pg, _, pgOk := l.group(parent.GroupID, -1); pgOk {
			pg.remaining--
			if parent.Status == InvocationJoined {
				pg.joinedCount++
			}
		}
		l.enqueueJoinIfReady(parent.GroupID)
	}
	l.header.NextID = nextID
	l.header.Revision++
	l.header.ScheduleCursor = cursor
	if willComplete {
		l.header.Completed = true
		l.clearActive()
	}
	obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
	return true, touchedGroupID, nil
}

func commitToStore[S any](ctx context.Context, store Store[S], expectedRevision uint64, c Change[S], obs *observation.Session) error {
	err := store.Commit(ctx, expectedRevision, c)
	if err != nil {
		outcome := model.OutcomeUnknown
		if errors.Is(err, ErrConflict) {
			outcome = model.OutcomeDiscarded
		}
		obs.ResolveSelected(ctx, outcome, c.Header.Revision, err)
	}
	return err
}

type batchPlan[S any] struct {
	ref          taskRef
	callID       string
	invSlot      int
	invID        string
	groupID      string
	branchIndex  int
	clearTimeout bool
	needsCallID  bool
	updatedInv   Invocation[S]
}

// planFastBatch returns a batchable single-invocation fast-path plan. It only
// accepts transitions that cannot complete the run or delete a group so any
// number of distinct invocations can be coalesced safely into one Change.
func (r *Runner[S]) planFastBatch(l *live[S], out workResult[S]) (batchPlan[S], bool) {
	if out.ref.isJoin || out.err != nil || isCallbackInterruption(out.err) {
		return batchPlan[S]{}, false
	}
	inv, slot, ok := l.invocation(out.ref.id, out.ref.slot)
	if !ok {
		return batchPlan[S]{}, false
	}
	var lg *liveGroup[S]
	if inv.GroupID != "" {
		var gOk bool
		lg, _, gOk = l.group(inv.GroupID, -1)
		if !gOk || inv.BranchIndex < 0 || inv.BranchIndex >= len(lg.group.Branches) || lg.group.Branches[inv.BranchIndex].InvocationID != inv.ID {
			return batchPlan[S]{}, false
		}
	}
	source := inv.Node
	n := out.node
	if n == nil || n.Spec.Name != source {
		n = r.node(source)
	}
	tr := model.ReadTransition(out.transition)
	plan := batchPlan[S]{
		ref:          out.ref,
		callID:       out.callID,
		invSlot:      slot,
		invID:        inv.ID,
		groupID:      inv.GroupID,
		branchIndex:  inv.BranchIndex,
		clearTimeout: lg != nil && lg.group.Branches[inv.BranchIndex].EntryTimeout != 0,
		updatedInv:   *inv,
	}
	plan.updatedInv.State = tr.State
	plan.updatedInv.Continuation = ""
	plan.updatedInv.WakeAt = time.Time{}
	plan.updatedInv.Attempt = 0
	switch tr.Action {
	case ActionCompleteBranch:
		if lg == nil || lg.group.JoinNode == "" {
			return batchPlan[S]{}, false
		}
		plan.updatedInv.Status = InvocationJoined
		plan.updatedInv.CallID = ""
		plan.updatedInv.Node = lg.group.JoinNode
		return plan, true
	case ActionEndBranch:
		if lg == nil {
			return batchPlan[S]{}, false
		}
		plan.updatedInv.Status = InvocationEnded
		plan.updatedInv.CallID = ""
		return plan, true
	case ActionContinue:
		if len(tr.Targets) > 0 {
			return batchPlan[S]{}, false
		}
		edge, err := r.resolveEdge(n, source, tr.Target)
		if err != nil {
			return batchPlan[S]{}, false
		}
		if edge.Join != nil {
			if lg == nil || lg.group.JoinNode != edge.Target {
				return batchPlan[S]{}, false
			}
			plan.updatedInv.Status = InvocationJoined
			plan.updatedInv.CallID = ""
			plan.updatedInv.Node = edge.Target
			return plan, true
		}
		plan.updatedInv.Status = InvocationReady
		plan.updatedInv.Node = edge.Target
		plan.needsCallID = true
		return plan, true
	default:
		return batchPlan[S]{}, false
	}
}

func (r *Runner[S]) commitFastBatch(ctx context.Context, l *live[S], plans []batchPlan[S], cursor uint64, store Store[S], obs *observation.Session, prepared map[string]workerTask[S]) error {
	nextID := l.header.NextID
	upserts := make([]Invocation[S], len(plans))
	var updatedGroups []ActivationGroup
	for i := range plans {
		p := &plans[i]
		u := p.updatedInv
		if p.needsCallID {
			u.CallID = model.AllocID(&nextID, "c")
		}
		upserts[i] = u
		if p.clearTimeout {
			idx := -1
			for j := range updatedGroups {
				if updatedGroups[j].ID == p.groupID {
					idx = j
					break
				}
			}
			if idx < 0 {
				if lg, _, ok := l.group(p.groupID, -1); ok {
					g := lg.group
					g.Branches = slices.Clone(lg.group.Branches)
					idx = len(updatedGroups)
					updatedGroups = append(updatedGroups, g)
				}
			}
			if idx >= 0 {
				updatedGroups[idx].Branches[p.branchIndex].EntryTimeout = 0
			}
		}
	}
	if store != nil {
		h := l.header.Clone()
		h.Revision = l.header.Revision + 1
		h.Steps = l.header.Steps + uint64(len(plans))
		h.NextID = nextID
		h.ScheduleCursor = cursor
		c := Change[S]{
			Header:            h,
			UpsertInvocations: upserts,
			UpsertGroups:      updatedGroups,
		}
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return err
		}
	}
	for i := range updatedGroups {
		if lg, _, ok := l.group(updatedGroups[i].ID, -1); ok {
			lg.group = updatedGroups[i]
		}
	}
	var touchedGroups []string
	for i := range plans {
		p := &plans[i]
		inv, slot, ok := l.invocation(p.invID, p.invSlot)
		if !ok {
			continue
		}
		oldStatus := inv.Status
		*inv = upserts[i]
		l.readyNodes -= b2i(oldStatus == InvocationReady)
		l.waitingInvocations -= b2i(oldStatus == InvocationWaiting)
		l.sleepingInvocations -= b2i(oldStatus == InvocationSleeping)
		l.readyNodes += b2i(inv.Status == InvocationReady)
		if inv.Status == InvocationReady {
			l.nodeQueue.push(taskRef{id: inv.ID, slot: slot, isJoin: false})
		}
		if p.groupID != "" {
			if lg, _, gOk := l.group(p.groupID, -1); gOk {
				if !oldStatus.Resolved() && inv.Status.Resolved() {
					lg.remaining--
				}
				if oldStatus != InvocationJoined && inv.Status == InvocationJoined {
					lg.joinedCount++
				}
			}
			if !slices.Contains(touchedGroups, p.groupID) {
				touchedGroups = append(touchedGroups, p.groupID)
			}
		}
	}
	for _, groupID := range touchedGroups {
		l.enqueueJoinIfReady(groupID)
		if len(prepared) > 0 {
			delete(prepared, groupID)
		}
	}
	l.header.NextID = nextID
	l.header.Revision++
	l.header.Steps += uint64(len(plans))
	l.header.ScheduleCursor = cursor
	obs.ResolveSelected(ctx, model.OutcomeCommitted, l.header.Revision, nil)
	return nil
}

func (r *Runner[S]) submit(ctx context.Context, l *live[S], c Change[S], store Store[S], obs *observation.Session) error {
	if err := ctx.Err(); err != nil {
		obs.ResolveSelected(ctx, model.OutcomeDiscarded, 0, err)
		return err
	}
	if l.header.Revision == math.MaxUint64 {
		obs.ResolveSelected(ctx, model.OutcomeDiscarded, 0, ErrExecutionLimit)
		return ErrExecutionLimit
	}
	c.Header.Revision = l.header.Revision + 1
	l.complete(&c)
	if store != nil {
		if err := commitToStore(ctx, store, l.header.Revision, c, obs); err != nil {
			return err
		}
	}
	l.install(c)
	obs.ResolveSelected(ctx, model.OutcomeCommitted, c.Header.Revision, nil)
	return nil
}
