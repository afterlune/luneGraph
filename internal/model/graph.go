package model

import (
	"context"
	"strings"
	"time"
)

// Start is the conventional name for a graph's initial entry node.
const Start = "start"

// NodeFunc performs one invocation and chooses its next control action. CallInfo
// carries a stable callback ID across recovery replays.
type NodeFunc[S any] func(context.Context, CallInfo, S) (Transition[S], error)

type callbackEmitter interface {
	Emit(ctx context.Context, call CallInfo, kind string, payload any)
}

// CallInfo identifies one logical user callback within a run. CallID is
// persisted before the callback can start and remains stable if recovery
// replays that callback. Use RunID and CallID as an application deduplication
// key, with an application-specific namespace when needed.
type CallInfo struct {
	// RunID identifies the execution.
	RunID string
	// InvocationID identifies the path, which may visit several nodes.
	InvocationID string
	// CallID is unique within the run and stable across replay of this callback.
	CallID string
	// Node is the name of the vertex executing this callback.
	Node string
	// Step is the cumulative count of completed node starts before this callback.
	Step uint64
	// BranchIndex is the branch index within an activation group (0 for root/linear paths).
	BranchIndex int
	// Attempt is the 1-based attempt number for this callback invocation.
	Attempt int
	emitter callbackEmitter
}

// Emit sends a non-persisted streaming progress event to the active Observer.
// It is a zero-allocation no-op when no Observer is configured.
func (c CallInfo) Emit(ctx context.Context, kind string, payload any) {
	if c.emitter != nil {
		c.emitter.Emit(ctx, c, kind, payload)
	}
}

// AttachEmitter wires a callback emitter onto call.
func AttachEmitter(call *CallInfo, e callbackEmitter) {
	if call != nil && e != nil {
		call.emitter = e
	}
}

// RetryPolicy configures durable backoff retries for a node or join callback.
// Zero disables retries (a single attempt runs).
type RetryPolicy struct {
	// MaxAttempts is the total number of attempts including the initial run.
	// Values <= 1 disable retries.
	MaxAttempts int
	// Initial is the backoff delay after the first failed attempt.
	Initial time.Duration
	// MaxDelay caps exponential backoff delay. Zero leaves the delay uncapped.
	MaxDelay time.Duration
	// Multiplier scales delay per failed attempt. Zero defaults to 2.0.
	Multiplier float64
	// Retryable optionally filters retryable errors. Nil retries all errors
	// except context.Canceled and TransitionError.
	Retryable func(error) bool
}

// Clone makes an independent copy of state before a user callback runs.
type Clone[S any] func(S) (S, error)

// BranchResult describes the final outcome of one child branch in an activation group.
type BranchResult[S any] struct {
	Index  int
	Target string
	Node   string
	Status InvocationStatus
	State  S
	Error  string
}

// OK reports whether the branch completed successfully and produced a valid State.
func (b BranchResult[S]) OK() bool { return b.Status == InvocationJoined }

// Failed reports whether the branch failed. Error contains the failure message.
func (b BranchResult[S]) Failed() bool { return b.Status == InvocationFailed }

// Ended reports whether the branch ended without producing a result.
func (b BranchResult[S]) Ended() bool { return b.Status == InvocationEnded }

// Resolved reports whether the branch reached a terminal status (joined, failed, or ended).
func (b BranchResult[S]) Resolved() bool { return b.Status.Resolved() }

// Pending reports whether the branch was still pending/running when the join was evaluated.
func (b BranchResult[S]) Pending() bool { return !b.Resolved() }

// MergeFunc combines branch outcomes that reached one activation group's join. CallInfo
// carries the activation group's stable join callback ID.
type MergeFunc[S any] func(context.Context, CallInfo, S, []BranchResult[S]) (S, error)

// FailureScope controls how a node or join error affects an execution.
type FailureScope uint8

const (
	FailInvocation FailureScope = iota
	FailGroup
	FailExecution
)

// NodeSpec registers a node and its default failure policy.
type NodeSpec[S any] struct {
	Name    string
	Run     NodeFunc[S]
	OnError FailureScope
	// Timeout bounds each callback attempt after admission. Zero disables it.
	Timeout time.Duration
	// Retry optionally enables durable exponential-backoff retries.
	Retry RetryPolicy
}

// JoinSpec merges branches from FanOutSource. It follows its sole outgoing
// edge after merging, or ends the parent branch when there is no edge.
type JoinSpec[S any] struct {
	Name         string
	FanOutSource string
	Merge        MergeFunc[S]
	OnError      FailureScope
	// Timeout bounds each Merge attempt after admission. Zero disables it.
	Timeout time.Duration
	// Retry optionally enables durable exponential-backoff retries for Merge.
	Retry  RetryPolicy
	Quorum int
	// CanMerge is a fast, deterministic, side-effect-free, read-only predicate.
	// It may be called repeatedly as branch outcomes change without cloning
	// parent or branch states; it must not mutate them or block. A panic is
	// handled as a join failure according to OnError.
	CanMerge func(parent S, branches []BranchResult[S]) bool
}

// Continuation adapts an untyped persisted payload to a typed transition handler.
type Continuation[S any] struct {
	Decode func([]byte) (any, error)
	Apply  func(context.Context, CallInfo, S, any) (Transition[S], error)
	// Timeout bounds each Apply attempt after admission. Zero disables it.
	Timeout time.Duration
}

// Config identifies a compiled graph and defines how state is copied.
type Config[S any] struct {
	DefinitionID string
	Clone        Clone[S]
	// Migrate optionally upgrades older or incompatible checkpoints before
	// validation in Recover, Resume, and Fork. Return changed=false when no
	// migration occurred so the runtime avoids unnecessary persistence writes.
	Migrate func(Checkpoint[S]) (migrated Checkpoint[S], changed bool, err error)
}

// CompiledEdge holds a pre-resolved outgoing edge target and direct target pointer.
type CompiledEdge[S any] struct {
	Target string
	Node   *CompiledNode[S]
	Join   *CompiledJoin[S]
}

// CompiledNode stores the node specification, its fan-out join, return target,
// and its outgoing edges.
type CompiledNode[S any] struct {
	Spec       NodeSpec[S]
	FanOutJoin *CompiledJoin[S]
	ReturnEdge CompiledEdge[S]
	Mounted    bool
	Edges      []CompiledEdge[S]
}

// CompiledJoin combines join specification and its unique outgoing edge target.
type CompiledJoin[S any] struct {
	Spec     JoinSpec[S]
	NextEdge CompiledEdge[S]
}

// CompiledContinuation holds registered typed continuation with sorted key.
type CompiledContinuation[S any] struct {
	Key  string
	Cont Continuation[S]
}

// CompiledGraph is the immutable definition consumed by the executor.
type CompiledGraph[S any] struct {
	ID            string
	Entry         string
	Clone         Clone[S]
	Migrate       func(Checkpoint[S]) (Checkpoint[S], bool, error)
	Nodes         []CompiledNode[S]
	Joins         []CompiledJoin[S]
	Continuations []CompiledContinuation[S]
	NodeByName    map[string]*CompiledNode[S]
	JoinByName    map[string]*CompiledJoin[S]
	ContByKey     map[string]*Continuation[S]
}

// ResolveTarget binds the target node or join pointer for a named destination.
func (g *CompiledGraph[S]) ResolveTarget(target string) CompiledEdge[S] {
	edge := CompiledEdge[S]{Target: target}
	if target != "" {
		edge.Node = g.NodeByName[target]
		edge.Join = g.JoinByName[target]
	}
	return edge
}

func ValidName(name string) bool {
	return name != "" && name == strings.TrimSpace(name)
}

func ValidScope(scope FailureScope) bool { return scope <= FailExecution }
