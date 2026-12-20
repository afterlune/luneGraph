package model

import "testing"

func TestReusableTransitionRemapsBranchesWithoutChangingCallerOrOtherMount(t *testing.T) {
	branches := []Branch[int]{{Target: "entry", State: 2}, {Target: "entry", State: 3}}
	tr := FanOut(1, branches...)
	branches[0].Target = "caller changed"
	a := ReadTransition(RemapTransition(tr, map[string]string{"entry": "a/entry"}, nil))
	b := ReadTransition(RemapTransition(tr, map[string]string{"entry": "b/entry"}, nil))
	original := ReadTransition(tr)
	if a.Branches[0].Target != "a/entry" || b.Branches[0].Target != "b/entry" || original.Branches[0].Target != "entry" || original.Branches[1].State != 3 {
		t.Fatalf("shared remapping: original=%+v a=%+v b=%+v", original, a, b)
	}
	unknownWait := ReadTransition(RemapTransition(Wait(1, "input"), nil, nil))
	if unknownWait.Target != "" || unknownWait.Continuation != "" || len(unknownWait.Targets) != 0 {
		t.Fatalf("unknown local wait name escaped: %+v", unknownWait)
	}
	unknownTargets := ReadTransition(RemapTransition(ToTargets(1, []string{"a", "b"}), nil, nil))
	if unknownTargets.Target != "" || len(unknownTargets.Targets) != 2 || unknownTargets.Targets[0] != "" || unknownTargets.Targets[1] != "" {
		t.Fatalf("unknown local target names escaped: %+v", unknownTargets)
	}
}
