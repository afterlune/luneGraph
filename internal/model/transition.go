package model

import "time"

// Action describes the control flow produced by a node.
type Action uint8

const (
	ActionContinue Action = iota + 1
	ActionWait
	ActionEndBranch
	ActionEndExecution
	ActionReturn
	ActionFanOut
	ActionCompleteBranch
	ActionSleep
)

// Transition is an explicit control decision constructed with To, ToTargets,
// Wait, Sleep, SleepUntil, FanOut, CompleteBranch, EndBranch, EndExecution, or Return.
// Its zero value is invalid when returned without an error.
type Transition[S any] struct {
	data TransitionData[S]
}

// TransitionData is the internal view consumed by definition and executor.
// It is intentionally not exported by the root graph facade.
type TransitionData[S any] struct {
	State        S
	Action       Action
	Target       string
	Targets      []string
	Branches     []Branch[S]
	Continuation string
	Delay        time.Duration
	WakeAt       time.Time
}

// AllTargets returns all targets as a slice.
func (d TransitionData[S]) AllTargets() []string {
	if len(d.Targets) > 0 {
		return d.Targets
	}
	if d.Target != "" {
		return []string{d.Target}
	}
	return nil
}

// Branch describes one runtime-created child invocation.
type Branch[S any] struct {
	Target string
	State  S
	// EntryTimeout overrides the target node timeout for each attempt of the
	// entry callback only. Zero inherits the node timeout; negative is invalid.
	EntryTimeout time.Duration
}

// To continues to the required target or fans out to additional declared targets.
func To[S any](state S, target string, additionalTargets ...string) Transition[S] {
	if len(additionalTargets) == 0 {
		return Transition[S]{data: TransitionData[S]{
			State:  state,
			Action: ActionContinue,
			Target: target,
		}}
	}
	targets := make([]string, 1, len(additionalTargets)+1)
	targets[0] = target
	targets = append(targets, additionalTargets...)
	return Transition[S]{data: TransitionData[S]{
		State:   state,
		Action:  ActionContinue,
		Target:  target,
		Targets: targets,
	}}
}

// ToTargets continues to the supplied runtime-generated targets. At least one
// target is required; an empty slice is rejected when the transition is applied.
func ToTargets[S any](state S, targets []string) Transition[S] {
	t := append([]string(nil), targets...)
	var single string
	if len(t) == 1 {
		single = t[0]
	}
	return Transition[S]{data: TransitionData[S]{
		State:   state,
		Action:  ActionContinue,
		Target:  single,
		Targets: t,
	}}
}

// Wait commits state and suspends this invocation for a registered continuation.
// The continuation's Apply handler returns the next Transition relative to the
// suspending node's declared outgoing edges.
func Wait[S any](state S, continuation string) Transition[S] {
	return Transition[S]{data: TransitionData[S]{
		State:        state,
		Action:       ActionWait,
		Continuation: continuation,
	}}
}

// Sleep commits state, waits for delay, and then invokes target.
// A negative delay is rejected when the transition runs.
func Sleep[S any](state S, delay time.Duration, target string) Transition[S] {
	return Transition[S]{data: TransitionData[S]{
		State:  state,
		Action: ActionSleep,
		Target: target,
		Delay:  delay,
	}}
}

// SleepUntil commits state, waits until wakeAt, and then invokes target.
// A zero wakeAt is rejected when the transition runs.
func SleepUntil[S any](state S, wakeAt time.Time, target string) Transition[S] {
	return Transition[S]{data: TransitionData[S]{
		State:  state,
		Action: ActionSleep,
		Target: target,
		WakeAt: wakeAt,
	}}
}

// FanOut creates an activation group with one independent child per branch.
func FanOut[S any](parent S, branches ...Branch[S]) Transition[S] {
	return Transition[S]{data: TransitionData[S]{State: parent, Action: ActionFanOut, Branches: append([]Branch[S](nil), branches...)}}
}

// CompleteBranch returns this invocation's state to its activation group's Merge.
func CompleteBranch[S any](state S) Transition[S] {
	return Transition[S]{data: TransitionData[S]{State: state, Action: ActionCompleteBranch}}
}

// EndBranch finishes the current invocation without producing a result.
func EndBranch[S any]() Transition[S] {
	return Transition[S]{data: TransitionData[S]{Action: ActionEndBranch}}
}

// EndExecution finishes the whole run with state as its final result.
func EndExecution[S any](state S) Transition[S] {
	return Transition[S]{data: TransitionData[S]{State: state, Action: ActionEndExecution}}
}

// Return leaves the current subgraph and continues at its mount point.
func Return[S any](state S) Transition[S] {
	return Transition[S]{data: TransitionData[S]{State: state, Action: ActionReturn}}
}

// ReadTransition exposes a value view to internal consumers. S and slices are
// borrowed read-only; mutations belong in the model's constructors/remapping.
func ReadTransition[S any](tr Transition[S]) TransitionData[S] { return tr.data }

// RemapTransition qualifies local names without modifying the original slices.
func RemapTransition[S any](tr Transition[S], targets, continuations map[string]string) Transition[S] {
	d := &tr.data
	if d.Action != ActionContinue && d.Action != ActionWait && d.Action != ActionFanOut && d.Action != ActionSleep {
		return tr
	}
	if d.Action == ActionContinue || d.Action == ActionSleep {
		if d.Target != "" {
			d.Target = targets[d.Target]
		}
	}
	if d.Action == ActionContinue && len(d.Targets) != 0 {
		d.Targets = append([]string(nil), d.Targets...)
		for i, target := range d.Targets {
			d.Targets[i] = targets[target]
		}
	}
	if d.Action == ActionFanOut && len(d.Branches) != 0 {
		d.Branches = append([]Branch[S](nil), d.Branches...)
		for i, branch := range d.Branches {
			d.Branches[i].Target = targets[branch.Target]
		}
	}
	if d.Action == ActionWait {
		d.Continuation = continuations[d.Continuation]
	}
	return tr
}

// MapTransition converts a Transition[C] into Transition[P] using mapState for
// the main state and mapBranch for FanOut branch states.
func MapTransition[C, P any](tr Transition[C], mapState func(C) (P, error), mapBranch func(C) (P, error)) (Transition[P], error) {
	d := tr.data
	out := TransitionData[P]{
		Action:       d.Action,
		Target:       d.Target,
		Targets:      append([]string(nil), d.Targets...),
		Continuation: d.Continuation,
		Delay:        d.Delay,
		WakeAt:       d.WakeAt,
	}
	if d.Action == 0 || d.Action == ActionEndBranch {
		return Transition[P]{data: out}, nil
	}
	state, err := mapState(d.State)
	if err != nil {
		return Transition[P]{}, err
	}
	out.State = state
	if d.Action == ActionFanOut && len(d.Branches) != 0 {
		out.Branches = make([]Branch[P], len(d.Branches))
		for i, b := range d.Branches {
			mapped, err := mapBranch(b.State)
			if err != nil {
				return Transition[P]{}, err
			}
			out.Branches[i] = Branch[P]{
				Target:       b.Target,
				State:        mapped,
				EntryTimeout: b.EntryTimeout,
			}
		}
	}
	return Transition[P]{data: out}, nil
}
