package executor

import (
	"cmp"
	"context"
	"slices"
	"time"
)

type liveGroup[S any] struct {
	group        ActivationGroup
	remaining    int
	joinedCount  int
	joinEnqueued bool
	join         *CompiledJoin[S]
}

// live owns the accepted execution position and its scheduling counts.
type live[S any] struct {
	header          Header
	final           *S
	finalVal        S
	failureOverride *FailureScope
	workspace       candidateWorkspace[S]

	// Small-Buffer Optimization (SBO)
	invInline   [4]Invocation[S]
	groupInline [2]liveGroup[S]

	invocations []Invocation[S]
	invIndex    map[string]int

	groups     []liveGroup[S]
	groupIndex map[string]int

	runner *Runner[S]

	nodeQueue readyQueue
	joinQueue readyQueue

	readyNodes          int
	waitingInvocations  int
	sleepingInvocations int
	sleepingGroups      int
}

func newLive[S any](cp Checkpoint[S], runner *Runner[S]) *live[S] {
	return initLive(&live[S]{}, cp, runner)
}

func initLiveStart[S any](l *live[S], runID string, runner *Runner[S], state S) *live[S] {
	l.header = Header{
		FormatVersion: CheckpointFormatVersion,
		RunID:         runID,
		DefinitionID:  runner.definitionID,
		Revision:      1,
		NextID:        3,
	}
	l.final = nil
	l.runner = runner
	l.invocations = l.invInline[:1]
	l.invocations[0] = Invocation[S]{
		ID:     "i1",
		CallID: "c2",
		Node:   runner.entry,
		State:  state,
		Status: InvocationReady,
	}
	l.groups = l.groupInline[:0]
	l.nodeQueue.push(taskRef{id: "i1", slot: 0, isJoin: false})
	l.readyNodes = 1
	return l
}

func initLive[S any](l *live[S], cp Checkpoint[S], runner *Runner[S]) *live[S] {
	l.header = cp.Header()
	if cp.Final != nil {
		l.finalVal = *cp.Final
		l.final = &l.finalVal
	} else {
		l.final = nil
	}
	l.runner = runner
	if len(cp.Invocations) <= len(l.invInline) {
		l.invocations = l.invInline[:0]
	} else {
		l.invocations = make([]Invocation[S], 0, len(cp.Invocations))
	}
	for _, v := range cp.Invocations {
		l.putInvocation(v)
	}

	if len(cp.Groups) <= len(l.groupInline) {
		l.groups = l.groupInline[:0]
	} else {
		l.groups = make([]liveGroup[S], 0, len(cp.Groups))
	}

	for _, g := range cp.Groups {
		rem, joined := 0, 0
		for _, b := range g.Branches {
			if inv, _, ok := l.invocation(b.InvocationID, -1); ok {
				if !inv.Status.Resolved() {
					rem++
				} else if inv.Status == InvocationJoined {
					joined++
				}
			}
		}
		l.putGroup(liveGroup[S]{group: g, remaining: rem, joinedCount: joined})
	}

	for i, inv := range l.invocations {
		if inv.Status == InvocationReady {
			l.nodeQueue.push(taskRef{id: inv.ID, slot: i, isJoin: false})
			l.readyNodes++
		} else if inv.Status == InvocationWaiting {
			l.waitingInvocations++
		} else if inv.Status == InvocationSleeping {
			l.sleepingInvocations++
		}
	}
	l.nodeQueue.orderAfter(cp.ScheduleCursor)

	for i := range l.groups {
		l.enqueueJoinIfReady(l.groups[i].group.ID)
	}
	return l
}

func resolved(status InvocationStatus) bool {
	return status.Resolved()
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (l *live[S]) enqueue(ref taskRef) {
	if ref.isJoin {
		if g, _, ok := l.group(ref.id, ref.slot); ok {
			g.joinEnqueued = true
		}
		l.joinQueue.push(ref)
	} else {
		l.nodeQueue.push(ref)
	}
}

func (l *live[S]) snapshot() Checkpoint[S] {
	h := l.header.Clone()
	var final *S
	if l.final != nil {
		final = new(*l.final)
	}
	cp := Checkpoint[S]{
		FormatVersion:    h.FormatVersion,
		RunID:            h.RunID,
		DefinitionID:     h.DefinitionID,
		Revision:         h.Revision,
		Steps:            h.Steps,
		NextID:           h.NextID,
		ScheduleCursor:   h.ScheduleCursor,
		Completed:        h.Completed,
		Final:            final,
		HadLocalFailures: h.HadLocalFailures,
		Failure:          h.Failure,
	}
	if len(l.invocations) > 0 {
		cp.Invocations = make([]Invocation[S], len(l.invocations))
		copy(cp.Invocations, l.invocations)
		slices.SortFunc(cp.Invocations, func(a, b Invocation[S]) int { return cmp.Compare(a.ID, b.ID) })
	}
	if len(l.groups) > 0 {
		cp.Groups = make([]ActivationGroup, len(l.groups))
		for i := range l.groups {
			cp.Groups[i] = l.groups[i].group
		}
		slices.SortFunc(cp.Groups, func(a, b ActivationGroup) int { return cmp.Compare(a.ID, b.ID) })
	}
	return cp
}

func (l *live[S]) invocation(id string, slotHint int) (*Invocation[S], int, bool) {
	if uint(slotHint) < uint(len(l.invocations)) && l.invocations[slotHint].ID == id {
		return &l.invocations[slotHint], slotHint, true
	}
	if l.invIndex != nil {
		if idx, ok := l.invIndex[id]; ok {
			return &l.invocations[idx], idx, true
		}
		return nil, -1, false
	}
	for i := range l.invocations {
		if l.invocations[i].ID == id {
			return &l.invocations[i], i, true
		}
	}
	return nil, -1, false
}

func (l *live[S]) getInvocation(id string) (Invocation[S], bool) {
	inv, _, ok := l.invocation(id, -1)
	if ok {
		return *inv, true
	}
	return Invocation[S]{}, false
}

func (l *live[S]) putInvocation(v Invocation[S]) int {
	if inv, idx, ok := l.invocation(v.ID, -1); ok {
		*inv = v
		return idx
	}
	return l.putNewInvocation(v)
}

func (l *live[S]) putNewInvocation(v Invocation[S]) int {
	idx := len(l.invocations)
	l.invocations = append(l.invocations, v)
	if len(l.invocations) > 8 {
		if l.invIndex == nil {
			l.invIndex = make(map[string]int, len(l.invocations))
			for i := range l.invocations {
				l.invIndex[l.invocations[i].ID] = i
			}
		} else {
			l.invIndex[v.ID] = idx
		}
	}
	return idx
}

func (l *live[S]) deleteInvocation(id string) {
	_, idx, ok := l.invocation(id, -1)
	if !ok {
		return
	}
	last := len(l.invocations) - 1
	if idx != last {
		l.invocations[idx] = l.invocations[last]
		if l.invIndex != nil {
			l.invIndex[l.invocations[idx].ID] = idx
		}
	}
	l.invocations[last] = Invocation[S]{}
	l.invocations = l.invocations[:last]
	if l.invIndex != nil {
		delete(l.invIndex, id)
		if len(l.invocations) <= 2 {
			l.invIndex = nil
		}
	}
}

func (l *live[S]) invocationCount() int {
	return len(l.invocations)
}

func (l *live[S]) hasReadyNode() bool {
	return l.readyNodes > 0
}

func (l *live[S]) hasSleeping() bool {
	return l.sleepingInvocations > 0 || l.sleepingGroups > 0
}

func (l *live[S]) wakeDue(now time.Time) {
	if l.sleepingInvocations > 0 {
		for i := range l.invocations {
			inv := &l.invocations[i]
			if inv.Status == InvocationSleeping && !inv.WakeAt.After(now) {
				inv.Status = InvocationReady
				inv.WakeAt = time.Time{}
				l.sleepingInvocations--
				l.readyNodes++
				l.nodeQueue.push(taskRef{id: inv.ID, slot: i, isJoin: false})
			}
		}
	}
	if l.sleepingGroups > 0 {
		for i := range l.groups {
			g := &l.groups[i]
			if !g.group.WakeAt.IsZero() && !g.group.WakeAt.After(now) {
				g.group.WakeAt = time.Time{}
				l.sleepingGroups--
				if l.joinEligible(g) && !g.joinEnqueued {
					g.joinEnqueued = true
					l.joinQueue.push(taskRef{id: g.group.ID, slot: i, isJoin: true})
				}
			}
		}
	}
}

func (l *live[S]) nextWakeAt() *time.Time {
	if !l.hasSleeping() {
		return nil
	}
	var earliest time.Time
	consider := func(t time.Time) {
		if t.IsZero() {
			return
		}
		if earliest.IsZero() || t.Before(earliest) {
			earliest = t
		}
	}
	if l.sleepingInvocations > 0 {
		for i := range l.invocations {
			if l.invocations[i].Status == InvocationSleeping {
				consider(l.invocations[i].WakeAt)
			}
		}
	}
	if l.sleepingGroups > 0 {
		for i := range l.groups {
			consider(l.groups[i].group.WakeAt)
		}
	}
	if earliest.IsZero() {
		return nil
	}
	u := earliest.UTC()
	return &u
}

func (l *live[S]) pending() []PendingInvocation {
	pending := make([]PendingInvocation, 0, l.waitingInvocations)
	for _, inv := range l.invocations {
		if inv.Status == InvocationWaiting {
			pending = append(pending, PendingInvocation{
				InvocationID: inv.ID,
				CallID:       inv.CallID,
				Node:         inv.Node,
				Continuation: inv.Continuation,
			})
		}
	}
	slices.SortFunc(pending, func(a, b PendingInvocation) int { return cmp.Compare(a.InvocationID, b.InvocationID) })
	return pending
}

func (l *live[S]) group(id string, slotHint int) (*liveGroup[S], int, bool) {
	if uint(slotHint) < uint(len(l.groups)) && l.groups[slotHint].group.ID == id {
		return &l.groups[slotHint], slotHint, true
	}
	if l.groupIndex != nil {
		if idx, ok := l.groupIndex[id]; ok {
			return &l.groups[idx], idx, true
		}
		return nil, -1, false
	}
	for i := range l.groups {
		if l.groups[i].group.ID == id {
			return &l.groups[i], i, true
		}
	}
	return nil, -1, false
}

func (l *live[S]) getGroup(id string) (ActivationGroup, bool) {
	lg, _, ok := l.group(id, -1)
	if ok {
		return lg.group, true
	}
	return ActivationGroup{}, false
}

func (l *live[S]) putGroup(g liveGroup[S]) int {
	if g.join == nil && g.group.JoinNode != "" && l.runner != nil {
		g.join = l.runner.join(g.group.JoinNode)
	}
	if existing, idx, ok := l.group(g.group.ID, -1); ok {
		l.sleepingGroups -= b2i(!existing.group.WakeAt.IsZero())
		l.sleepingGroups += b2i(!g.group.WakeAt.IsZero())
		*existing = g
		return idx
	}
	l.sleepingGroups += b2i(!g.group.WakeAt.IsZero())
	idx := len(l.groups)
	l.groups = append(l.groups, g)
	if len(l.groups) > 8 {
		if l.groupIndex == nil {
			l.groupIndex = make(map[string]int, len(l.groups))
			for i := range l.groups {
				l.groupIndex[l.groups[i].group.ID] = i
			}
		} else {
			l.groupIndex[g.group.ID] = idx
		}
	}
	return idx
}

func (l *live[S]) deleteGroup(id string) {
	existing, idx, ok := l.group(id, -1)
	if !ok {
		return
	}
	l.sleepingGroups -= b2i(!existing.group.WakeAt.IsZero())
	last := len(l.groups) - 1
	if idx != last {
		l.groups[idx] = l.groups[last]
		if l.groupIndex != nil {
			l.groupIndex[l.groups[idx].group.ID] = idx
		}
	}
	l.groups[last] = liveGroup[S]{}
	l.groups = l.groups[:last]
	if l.groupIndex != nil {
		delete(l.groupIndex, id)
		if len(l.groups) <= 2 {
			l.groupIndex = nil
		}
	}
}

func (l *live[S]) joinEligible(g *liveGroup[S]) bool {
	if g == nil {
		return false
	}
	if !g.group.WakeAt.IsZero() {
		return false
	}
	if g.remaining == 0 {
		return true
	}
	join := g.join
	if join == nil {
		return false
	}
	if join.Spec.CanMerge != nil {
		return true
	}
	if join.Spec.Quorum > 0 && g.joinedCount >= join.Spec.Quorum {
		return true
	}
	return false
}

func (l *live[S]) valid(ref taskRef) bool {
	if ref.isJoin {
		g, _, ok := l.group(ref.id, ref.slot)
		return ok && l.joinEligible(g)
	}
	v, _, ok := l.invocation(ref.id, ref.slot)
	return ok && v.Status == InvocationReady
}

func (l *live[S]) enqueueJoinIfReady(id string) {
	if id == "" {
		return
	}
	g, idx, ok := l.group(id, -1)
	if !ok || g.joinEnqueued {
		return
	}
	if l.joinEligible(g) {
		g.joinEnqueued = true
		l.joinQueue.push(taskRef{id: id, slot: idx, isJoin: true})
	}
}

func isRunning(running map[runningKey]context.CancelFunc, ref taskRef) bool {
	_, busy := running[ref.key()]
	return busy
}

func (l *live[S]) next(nodes bool, running map[runningKey]context.CancelFunc) (taskRef, bool) {
	// First drain eligible joins from joinQueue
	nJoins := l.joinQueue.len()
	for range nJoins {
		ref := l.joinQueue.pop()
		g, slot, ok := l.group(ref.id, ref.slot)
		if !ok || !l.joinEligible(g) {
			if ok {
				g.joinEnqueued = false
			}
			continue
		}
		ref.slot = slot
		if isRunning(running, ref) {
			l.joinQueue.push(ref)
			continue
		}
		return ref, true
	}

	if !nodes {
		return taskRef{}, false
	}

	// Then drain ready nodes from nodeQueue
	nNodes := l.nodeQueue.len()
	for range nNodes {
		ref := l.nodeQueue.pop()
		inv, slot, ok := l.invocation(ref.id, ref.slot)
		if !ok || inv.Status != InvocationReady {
			continue
		}
		ref.slot = slot
		if isRunning(running, ref) {
			l.nodeQueue.push(ref)
			continue
		}
		return ref, true
	}

	return taskRef{}, false
}

func (l *live[S]) clearActive() {
	clear(l.invocations)
	l.invocations = l.invInline[:0]
	l.invIndex = nil
	clear(l.groups)
	l.groups = l.groupInline[:0]
	l.groupIndex = nil
	l.nodeQueue.clear()
	l.joinQueue.clear()
	l.readyNodes = 0
	l.waitingInvocations = 0
	l.sleepingInvocations = 0
	l.sleepingGroups = 0
}

func (l *live[S]) install(c Change[S]) {
	l.header = c.Header.Clone()
	if c.Final != nil {
		l.finalVal = *c.Final
		l.final = &l.finalVal
	} else {
		l.final = nil
	}
	if c.Header.Completed {
		l.clearActive()
		return
	}

	for _, id := range c.DeleteInvocations {
		old, _, exists := l.invocation(id, -1)
		if exists {
			l.readyNodes -= b2i(old.Status == InvocationReady)
			l.waitingInvocations -= b2i(old.Status == InvocationWaiting)
			l.sleepingInvocations -= b2i(old.Status == InvocationSleeping)
			if old.GroupID != "" {
				if g, _, gExists := l.group(old.GroupID, -1); gExists {
					if !old.Status.Resolved() {
						g.remaining--
					} else if old.Status == InvocationJoined {
						g.joinedCount--
					}
				}
			}
			oldGroup := old.GroupID
			l.deleteInvocation(id)
			l.enqueueJoinIfReady(oldGroup)
		}
	}

	for _, v := range c.UpsertInvocations {
		old, _, exists := l.invocation(v.ID, -1)
		oldGroup := ""
		if exists {
			oldGroup = old.GroupID
			l.readyNodes -= b2i(old.Status == InvocationReady)
			l.waitingInvocations -= b2i(old.Status == InvocationWaiting)
			l.sleepingInvocations -= b2i(old.Status == InvocationSleeping)
			if old.GroupID != "" {
				if g, _, gExists := l.group(old.GroupID, -1); gExists {
					if !old.Status.Resolved() {
						g.remaining--
					} else if old.Status == InvocationJoined {
						g.joinedCount--
					}
				}
			}
		}
		slot := l.putInvocation(v)
		l.readyNodes += b2i(v.Status == InvocationReady)
		l.waitingInvocations += b2i(v.Status == InvocationWaiting)
		l.sleepingInvocations += b2i(v.Status == InvocationSleeping)
		if v.GroupID != "" {
			if g, _, gExists := l.group(v.GroupID, -1); gExists {
				if !v.Status.Resolved() {
					g.remaining++
				} else if v.Status == InvocationJoined {
					g.joinedCount++
				}
			}
		}
		if v.Status == InvocationReady {
			l.nodeQueue.push(taskRef{id: v.ID, slot: slot, isJoin: false})
		}
		l.enqueueJoinIfReady(oldGroup)
		if v.GroupID != oldGroup {
			l.enqueueJoinIfReady(v.GroupID)
		}
	}

	for _, id := range c.DeleteGroups {
		l.deleteGroup(id)
	}

	for _, g := range c.UpsertGroups {
		rem, joined := 0, 0
		for _, b := range g.Branches {
			if child, _, exists := l.invocation(b.InvocationID, -1); exists {
				if !child.Status.Resolved() {
					rem++
				} else if child.Status == InvocationJoined {
					joined++
				}
			}
		}
		enqueued := false
		if g.WakeAt.IsZero() {
			if existing, _, ok := l.group(g.ID, -1); ok {
				enqueued = existing.joinEnqueued
			}
		}
		l.putGroup(liveGroup[S]{group: g, remaining: rem, joinedCount: joined, joinEnqueued: enqueued})
		l.enqueueJoinIfReady(g.ID)
	}
}

func (l *live[S]) complete(c *Change[S]) {
	if c.Header.Completed {
		return
	}
	active := l.invocationCount() + len(c.UpsertInvocations) - len(c.DeleteInvocations)
	for _, v := range c.UpsertInvocations {
		if _, _, ok := l.invocation(v.ID, -1); ok {
			active--
		}
	}
	groups := len(l.groups) + len(c.UpsertGroups) - len(c.DeleteGroups)
	if groups != 0 {
		return
	}
	if active == 0 {
		c.Header.Completed = true
		return
	}
	if groups == 0 && len(c.UpsertInvocations) == 1 && c.UpsertInvocations[0].Status.Resolved() {
		c.Header.Completed = true
		c.UpsertInvocations = nil
		c.DeleteInvocations = nil
	}
}
