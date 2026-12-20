package executor

import (
	"errors"
	"testing"
	"time"
)

func assertLiveCounts(t *testing.T, l *live[int]) {
	t.Helper()
	cp := l.snapshot()
	ready, waiting, sleeping := 0, 0, 0
	for _, inv := range cp.Invocations {
		switch inv.Status {
		case InvocationReady:
			ready++
		case InvocationWaiting:
			waiting++
		case InvocationSleeping:
			sleeping++
		}
	}
	if ready != l.readyNodes || waiting != l.waitingInvocations || sleeping != l.sleepingInvocations {
		t.Fatalf("counts ready=%d/%d waiting=%d/%d sleeping=%d/%d", ready, l.readyNodes, waiting, l.waitingInvocations, sleeping, l.sleepingInvocations)
	}
	sleepingGroups := 0
	for _, g := range cp.Groups {
		if !g.WakeAt.IsZero() {
			sleepingGroups++
		}
		unresolved, joined := 0, 0
		for _, branch := range g.Branches {
			id := branch.InvocationID
			found := false
			for _, inv := range cp.Invocations {
				if inv.ID != id {
					continue
				}
				found = true
				switch inv.Status {
				case InvocationReady, InvocationWaiting, InvocationGroup:
					unresolved++
				case InvocationJoined:
					joined++
				}
			}
			if !found {
				t.Fatalf("group %s missing child %s", g.ID, id)
			}
		}
		lg, _, ok := l.group(g.ID, -1)
		if !ok || lg.remaining != unresolved || lg.joinedCount != joined {
			t.Fatalf("group %s remaining=%d/%d joined=%d/%d", g.ID, lg.remaining, unresolved, lg.joinedCount, joined)
		}
	}
	if sleepingGroups != l.sleepingGroups {
		t.Fatalf("sleepingGroups=%d/%d", sleepingGroups, l.sleepingGroups)
	}
}

func TestLiveInstallKeepsCountsAcrossNestedSettlementAndFailure(t *testing.T) {
	l := newLive(nestedCandidatePosition(), nil)
	assertLiveCounts(t, l)
	inv, _ := l.getInvocation("i9")
	inv.Status = InvocationWaiting
	l.install(Change[int]{Header: l.header.Clone(), UpsertInvocations: []Invocation[int]{inv}})
	assertLiveCounts(t, l)
	inv, _ = l.getInvocation("i10")
	inv.Status = InvocationReady
	l.install(Change[int]{Header: l.header.Clone(), UpsertInvocations: []Invocation[int]{inv}})
	assertLiveCounts(t, l)
	// Settle one nested activation while its sibling and outer waiter remain.
	inv, _ = l.getInvocation("i3")
	inv.Status, inv.ChildGroupID = InvocationJoined, ""
	l.install(Change[int]{Header: l.header.Clone(), UpsertInvocations: []Invocation[int]{inv}, DeleteInvocations: []string{"i6", "i7"}, DeleteGroups: []string{"g5"}})
	assertLiveCounts(t, l)
	if l.valid(taskRef{id: "g5", isJoin: true}) {
		t.Fatal("settled activation is still runnable")
	}
	r := executorTestRunner(t, "unused", nil, []JoinSpec[int]{{Name: "inner-join", OnError: FailGroup}}, nil, nil, nil)
	// Test the same enclosing-group collection used when a Merge fails. g5 is
	// ready in a fresh position, so no user callback or scheduling is needed.
	l = newLive(nestedCandidatePosition(), nil)
	candidate, err := r.resultChange(l, workResult[int]{ref: taskRef{id: "g5", isJoin: true}, err: errors.New("merge failed")}, 0)
	change := candidate.Change
	if err != nil || candidate.TerminalErr != nil {
		t.Fatalf("local failure = %v %v", err, candidate.TerminalErr)
	}
	l.install(change)
	assertLiveCounts(t, l)
	lg0, _, ok := l.group("g0", -1)
	if len(l.groups) != 1 || !ok || lg0.remaining != 1 || !l.header.HadLocalFailures {
		t.Fatal("failure did not remove exactly its enclosing activation")
	}
	parent, _ := l.getInvocation("i1")
	other, ok := l.getInvocation("i90")
	if parent.Status != InvocationFailed || !ok || other.Status != InvocationWaiting || l.valid(taskRef{id: "g5", isJoin: true}) {
		t.Fatal("failure affected unrelated waiter or retained a removed task")
	}
	header := l.header.Clone()
	header.Completed = true
	l.install(Change[int]{Header: header})
	assertLiveCounts(t, l)
	if l.invocationCount() != 0 || l.nodeQueue.len() != 0 || l.joinQueue.len() != 0 || len(l.groups) != 0 {
		t.Fatal("terminal position retained active storage")
	}
}

func TestLiveSleepingGroupsCounts(t *testing.T) {
	t1 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(10 * time.Second)
	cp := Checkpoint[int]{
		FormatVersion: CheckpointFormatVersion,
		RunID:         "sleep-groups",
		DefinitionID:  "d",
		Revision:      1,
		NextID:        10,
		Invocations: []Invocation[int]{
			{ID: "i1", Node: "fork", Status: InvocationGroup, ChildGroupID: "g1"},
			{ID: "i2", Node: "join", Status: InvocationJoined, GroupID: "g1", BranchIndex: 0},
		},
		Groups: []ActivationGroup{{
			ID:       "g1",
			CallID:   "c3",
			Source:   "fork",
			ParentID: "i1",
			JoinNode: "join",
			Branches: []ActivationBranch{{InvocationID: "i2", Target: "w"}},
			WakeAt:   t1,
		}},
	}
	l := newLive(cp, nil)
	assertLiveCounts(t, l)
	if !l.hasSleeping() || l.sleepingGroups != 1 || l.nextWakeAt() == nil || !l.nextWakeAt().Equal(t1) {
		t.Fatalf("init sleeping=%d next=%v", l.sleepingGroups, l.nextWakeAt())
	}

	// Update WakeAt on existing group.
	g, _ := l.getGroup("g1")
	g.WakeAt = t2
	l.install(Change[int]{Header: l.header.Clone(), UpsertGroups: []ActivationGroup{g}})
	assertLiveCounts(t, l)
	if l.sleepingGroups != 1 || !l.nextWakeAt().Equal(t2) {
		t.Fatalf("update sleeping=%d next=%v", l.sleepingGroups, l.nextWakeAt())
	}

	// Wake due clears WakeAt and decrements sleepingGroups.
	l.wakeDue(t2)
	assertLiveCounts(t, l)
	if l.hasSleeping() || l.nextWakeAt() != nil {
		t.Fatalf("after wakeDue sleeping=%d next=%v", l.sleepingGroups, l.nextWakeAt())
	}

	// Re-arm and delete sleeping group.
	g.WakeAt = t2
	l.install(Change[int]{Header: l.header.Clone(), UpsertGroups: []ActivationGroup{g}})
	assertLiveCounts(t, l)
	l.install(Change[int]{Header: l.header.Clone(), DeleteGroups: []string{"g1"}})
	assertLiveCounts(t, l)
	if l.hasSleeping() || l.sleepingGroups != 0 {
		t.Fatalf("after delete sleeping=%d", l.sleepingGroups)
	}
}
