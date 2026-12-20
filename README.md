# lune-graph

A strongly typed, resumable, durable graph execution runtime for Go. Graphs define
nodes and allowed edges; each execution owns its evolving state. The core
handles scheduling, branches, joins, waiting and recovery. Models, tools,
permissions and agent policy belong to applications.

**Current changes are unreleased.** Checkpoint format 10 rejects earlier formats
without automatic migration (use `Config.Migrate` to upgrade stored checkpoints
before validation). Built-in SQLite persistence (`checkpoint/sqlite`) and
the `modernc.org/sqlite` dependency have been removed so the entire module uses
only the Go standard library. See
[CHANGELOG](CHANGELOG.md), [execution contract](docs/execution-semantics.md),
and [Store guide](docs/store-implementation.md). Requires Go 1.27.5 or newer.

The entire module uses only the Go standard library with zero third-party
dependencies. The core is imported as `graph` from
`github.com/afterlune/luneGraph`. Persistence is database-agnostic via
`graph.Store[S]`; built-in `checkpoint` provides `StateCodec[S]`, validation
helpers, `checkpoint/memory`, and the `checkpoint/storetest` contract suite.
Implementation is separated into internal/definition, internal/executor,
internal/model and internal/observation. Compilation flattens subgraphs into
pre-resolved node and join pointer edges before handing the immutable topology
to the Runner. The runtime also uses zero-alloc ID lookup tables and in-place
fast commit for high-throughput single-step, fan-out, and join execution
(both in-memory and durable). Persistence and logging are separate packages. License: Apache-2.0.

## A small graph

```go
package main

import (
    "context"
    "fmt"
    graph "github.com/afterlune/luneGraph"
)

func main() {
    g := graph.New[int]("count")
    if err := g.AddNode(graph.NodeSpec[int]{
        Name: "count", OnError: graph.FailExecution,
        Run: func(_ context.Context, call graph.CallInfo, n int) (graph.Transition[int], error) {
            if n == 3 { return graph.EndExecution(n), nil }
            return graph.To(n+1, "count"), nil
        },
    }); err != nil { panic(err) }
    if err := g.AddEdge("count", "count"); err != nil { panic(err) }
    runner, err := g.Compile(graph.Config[int]{
        DefinitionID: "counter-v1", Clone: graph.ValueClone[int],
    })
    if err != nil { panic(err) }
    execution, result, err := runner.Start(context.Background(), "run-1", 0, nil, graph.Options{})
    if err != nil { panic(err) }
    if result.Status != graph.StatusCompleted { panic(result.Status) }
    fmt.Println(*result.Final) // 3
    checkpoint, err := execution.Checkpoint()
    if err != nil { panic(err) }
    fmt.Println(checkpoint.Steps) // 4
}
```

Compile copies the builder; subsequent builder mutations do not change its
Runner. Concurrent executions may share the Runner when callbacks and Clone are
concurrency safe. Treat returned checkpoints as immutable.

## Control flow and state

`Transition[S]` is a value constructed only with the functions below. Its fields
are private; use these constructors instead of raw action/field combinations.
Returning its zero value with a nil error is an invalid transition. A zero value
alongside a callback error remains valid error-return syntax. Constructors copy
target and branch slices; returned state follows the ownership-transfer contract.

| Decision | Behavior |
| --- | --- |
| To(state, target, moreTargets...) | Follow declared edges; multiple targets create an activation |
| ToTargets(state, targets) | Follow a runtime-generated target slice |
| FanOut(parent, branches...) | Create a dynamic zero-or-more task activation using declared targets |
| CompleteBranch(state) | Return this task's result to its current group's Merge |
| Wait(state, continuation) | Commit state, await input, then run continuation `Apply` returning `(Transition[S], error)` |
| Sleep(state, delay, target) | Persist `InvocationSleeping` until `now + delay`, then resume at `target` |
| SleepUntil(state, wakeAt, target) | Persist `InvocationSleeping` until `wakeAt`, then resume at `target` |
| EndBranch[S]() | End this path and discard its business result |
| EndExecution(state) | Finish the run, supply Final, cancel/drain other tasks |
| Return(state) | Leave a mounted subgraph through its sole exit |

Set `JoinSpec.FanOutSource` to the name of the node that dispatches the
branches. Each activation joins only its own children. FanOut branches can
repeat targets and carry independent states. When a source node has a JoinSpec,
zero and one branch still pass through a normal activation and Merge. When a
source node has no JoinSpec, zero branches immediately end the parent path
without creating a group or allocating a Merge CallID, while one or more
branches run as an unjoined activation group (with `CompleteBranch` rejected)
until all children end.
Merge receives a clone of the state saved by FanOut, then ordered branch
outcomes as `[]BranchResult[S]`. Each `BranchResult` reports `Index`, `Target`,
`Node`, `Status`, `State`, and `Error` (with helpers `b.OK()`, `b.Failed()`,
`b.Ended()`, `b.Resolved()`, `b.Pending()`). Healthy values can be extracted directly using `BranchValues(branches)`.
This gives parent and Lead nodes full visibility into partial branch failures and
ended tasks, supporting tolerant aggregation. Workers can dispatch nested tasks
from the same declared graph; CompleteBranch returns to their immediate activation
group without storing the caller's join name in state.
Merge runs independently: branch arrivals commit before Merge starts, and other
branches can advance while it runs. A rejected Merge replays independently with
its original CallID. Revision includes Merge commits; Steps counts node outcomes.

Node and Merge callbacks support per-attempt timeouts through `NodeSpec.Timeout`
and `JoinSpec.Timeout`, and durable exponential-backoff retries through
`NodeSpec.Retry` and `JoinSpec.Retry` (`RetryPolicy` with `MaxAttempts`,
`Initial`, `MaxDelay`, `Multiplier`, and optional `Retryable` filter).
`CallInfo.Attempt` reports the 1-based attempt number. `Branch.EntryTimeout`
overrides the entry node timeout for each attempt of that branch's initial
callback; zero inherits the node default.
It is not a deadline for the whole branch. A successful entry outcome clears the
override in the same commit, including Wait, loops, Return and nested fan-out.
Later nodes use their own timeouts. Rejected outcomes retain the override and
CallID for replay; each replay gets the configured duration again. Failed branches
may retain the configured entry timeout for inspection. Negative durations are
invalid. Callbacks must cooperate with cancellation.

The runtime derives a context with `context.WithTimeout` for callback execution.
An expired deadline produces `context.DeadlineExceeded` even if the callback
returns nil. Failure handling follows the callback's `OnError` policy.

Speculative joins and branch pruning are supported via `JoinSpec.Quorum` (integer
threshold of successful branches) or `JoinSpec.CanMerge` (predicate over parent
and branch results); a join must choose one strategy. `CanMerge` may run
repeatedly, so it must be fast, deterministic, side-effect-free, non-blocking,
and read-only. It receives parent and branch states directly without cloning
(zero-copy by default); `Merge` still receives fresh clones when `CanMerge`
returns `true`. Do not mutate them. A predicate
panic follows the join's `OnError` policy; a Clone error preserves the last
committed position without terminal failure. When the selected condition is met,
`Merge` runs early; `BranchResult.Resolved()` reports whether a branch finished,
while `BranchResult.Pending()` identifies uncompleted tasks. Upon join commit,
remaining running and pending branches in the group are cancelled and pruned.
If quorum cannot be met due to branch failures, the join safely falls back to
standard execution when all branches settle.

AddSubgraph mounts a Graph with the same S. MountSubgraph[P, C] mounts a child
Graph with a different state type C via a SubgraphAdapter[P, C] (Extract and
Inject), adapting nodes, joins, and continuations at compile time without
changing the runtime checkpoint format. Compile expands it into the same
compiled graph and checkpoint, using qualified names such as `worker/review`.
A mount has at most one exit. Return follows that exit or ends its invocation.
Change `DefinitionID` when a definition is incompatible with stored execution
positions.

Clone must copy every mutable reference a callback can change, including values
inside containers. Copying a `map[string][]byte` alone still shares its byte
slices. The [runnable Clone example](clone_example_test.go) copies both levels
and preserves nil and non-nil empty values for its state type. Choose a Clone
that preserves your own state's required semantics. The same contract applies
to fan-out copies and Merge inputs; callbacks must not keep modifying returned
state after transferring its ownership to the runtime.

ValueClone is for scalars/immutable state. JSONClone is convenient only when S
survives a semantics-preserving JSON round trip: unexported and ignored fields
are lost, and interface values can change type. Prefer manual Clone for hot
paths. Keep large content externally and store references in S.

## Waiting and durable execution

RegisterContinuation adapts a typed payload decoder and handler returning
`(Transition[S], error)` to persisted bytes. RegisterContinuationSpec adds
optional per-attempt `Timeout` for `Apply` (paired with `JSONDecode[P]` for JSON
payloads). RegisterJSONContinuation uses JSON. Wait names that continuation;
`Apply` returns the next `Transition[S]` directly (supporting dynamic routing,
`Wait`, `Sleep`, `FanOut`, `CompleteBranch`, `EndBranch`, `EndExecution`, or
`Return` without an extra routing node).
Decode and Clone must be side-effect-free, and callbacks used by shared Runners
must be concurrency safe.
Nil interface payloads and typed nil values retain their decoded Go semantics.
ResumeInput identifies a specific wait using InvocationID and its original
waiting CallID; both fields are required. Empty or mismatched CallIDs, duplicate
invocations and non-waiting addresses return ErrInvalidResumeInput (check with
errors.Is) with StatusFailed, without an execution-level Failure or an input
commit. All inputs decode sequentially before any `Limiter` admission, `ContinuationSpec.Timeout`,
`MaxSteps`, `MaxInvocations`, or `Apply`; accepted inputs then commit
individually. For untrusted external payloads, bound batch length, payload size
(for example via `JSONDecodeWithLimit[P](maxBytes)`), and JSON
nesting/complexity before calling `Resume`, `Recover`, or `Advance`. A later error preserves the accepted
prefix. Keep input outside the runtime until the application has reconciled its
original waiting identity against authoritative state.

Capture the identity when the input is created, and reuse that identity on retry:

```go
waiting := execution.Pending()[0] // Select the intended waiting invocation.
input := graph.ResumeInput{
    InvocationID: waiting.InvocationID,
    CallID: waiting.CallID,
    Payload: payload,
}
result, err := execution.Advance(ctx, []graph.ResumeInput{input}, graph.Options{})
```

Never replace an old input's CallID with the latest waiting CallID. Identity
checks prevent rebinding to another wait; they do not grant exclusive execution
or acknowledge external input delivery.

The [runnable partial-input example](resume_example_test.go) records RunID,
InvocationID, original waiting CallID and an owned payload. After an uncertain
commit, it loads the checkpoint and selects only inputs whose original waiting
identity is still pending. Unmatched records remain available for application
reconciliation; a changed CallID alone does not prove that a payload succeeded.
Terminal runs and an empty matching set do not receive inputs. `Resume` opens a
checkpoint as a new in-memory execution and checks its revision against the
Store. Return conflicts and uncertain errors to the caller for another
reconciliation decision; the example adds no automatic retry or acknowledgement.

This reconciliation path performs an explicit Load plus Resume's own full Load.
It can therefore materialize a full checkpoint twice. Callback side effects
still need application idempotency across concurrent replays.

Start, Resume and Recover return an `Execution` handle and the result of that
call. `Execution.Advance` continues the same live scheduler state; when a Store
is attached, it checks the persisted header revision before advancing.
`Execution.Checkpoint` creates an independent full checkpoint only when needed,
and `Execution.Pending` lists waiting continuation identities without copying
their state. Concurrent calls on one handle return `ErrConcurrentExecution`
(or `nil` from `Pending`) without blocking; applications can still make
progress from another handle, but the Store's revision check will reject a stale
advance. Recover loads by RunID and is the cold-open path. Fork validates and
clones an active checkpoint into a new run with revision 1; it returns that
checkpoint without invoking node, join, or continuation callbacks or emitting
execution events. When a Store is provided, Fork creates the new run there. Call
Recover to drive a persisted fork, or Resume the returned checkpoint without a
Store. Observation begins with that explicit execution call. Completed runs
cannot be resumed or forked; Recover can inspect terminal results without
invoking callbacks. Advance rejects every terminal handle with ErrRunCompleted,
with or without a Store and regardless of supplied inputs. A durable stale handle
still fails its Store revision check first. After a successful Load, Recover validates
the checkpoint identity and topology before exposing a handle; invalid data takes
precedence over cancellation detected after Load. A valid post-load cancelled
position can return a handle for later use, without executing callbacks.

```go
store, err := memory.New(cloneState) // or your own graph.Store[State] backend
if err != nil { return err }
execution, result, err := runner.Start(ctx, "run-1", initial, store, graph.Options{})
// Reopen with the same graph definition and DefinitionID in another process:
execution, result, err = runner.Recover(ctx, "run-1", inputs, store, graph.Options{})
// Within this process, continue the same live execution without reloading all states:
result, err = execution.Advance(ctx, moreInputs, graph.Options{})
```

Additional runtime and production-ops options:
- **Durable timers & retries**: `Sleep` / `SleepUntil` and `RetryPolicy` persist
  `InvocationSleeping` / `WakeAt`. Set `Options.WaitForTimers: true` to block
  until timers fire; otherwise the call returns `StatusWaiting` with
  `Result.NextWakeAt`.
- **Opportunistic group commit**: `Options.MaxCommitBatch` coalesces up to N
  already-ready fast-path worker completions into a single `Store.Commit`.
- **Non-persisted streaming**: `CallInfo.Emit(ctx, kind, payload)` emits
  `OperationEmit` events (`Event.StreamKind`, `Event.StreamPayload`) to the
  active `Observer` with zero allocations when no observer is configured.
  `observe.NewSlog` logs `stream_kind` and omits `StreamPayload`.
- **Checkpoint migration**: `Config.Migrate` upgrades older or incompatible
  checkpoints before validation in `Recover`, `Resume`, and `Fork`.
- **Distributed per-run locking**: `Options.Locker` serializes `Start`,
  `Recover`, `Resume`, and `Advance` per `runID`; release is always invoked with
  a non-canceled context.

Import `checkpoint`, `checkpoint/memory`, and `checkpoint/storetest` from the
module's corresponding subpackages. Custom persistent Stores can reuse
`checkpoint.StateCodec[S]` (which encodes `S` only; execution metadata is stored
separately) and the `checkpoint.Validate*` / `checkpoint.ValidName` helpers.
Memory Store is in `checkpoint/memory` and requires an independent-copy Clone.

Store.Commit(expectedRevision, Change[S]) atomically applies changed records.
Custom Stores implement Create, Load, LoadHeader, Commit and single-run Delete;
all methods must be safe for concurrent calls across executions and runners.
LoadHeader returns only revision and scheduling metadata for warm-handle conflict
checks; it must not materialize invocation states. ErrConflict
guarantees no write; other Store errors can leave the outcome uncertain. Reload
before replay. Load returns Invocations and Groups sorted by ascending
lexicographic ID; ActivationGroup.Branches preserves fan-out order and its
metadata. CAS
does not grant exclusive execution ownership. Multi-run cleanup is caller-owned;
repeated Delete calls do not form an atomic batch.

## Outcomes and effects

Nodes, Merge and Apply receive persisted CallInfo.CallID. Use namespace + RunID +
CallID for idempotency or effect reconciliation. Crash/cancellation can replay a
pending callback. This is at-least-once; external effects are application owned.
Clone and Decode must have no effects. [The effect example](examples/effects)
shows transactional receipts.

Local branch error messages remain in their activation until it settles; terminal
failure messages and panic stacks remain in the terminal checkpoint. Return errors
whose text is suitable for persistence and logging. Persistent backends typically
store this metadata as plain JSON independently of StateCodec; encrypting S alone
does not encrypt it.

FailInvocation is the default: local failure can produce nil error and
StatusCompletedWithFailures. FailGroup removes its activation subtree; at the
root it becomes FailExecution. When a nested group fails, the parent branch retains
the original error message for its enclosing Merge. FailExecution records a
terminal Failure; Recover
returns ErrRunFailed and its stored message. Invalid transitions, Clone errors
and cancellation do not create a failed terminal. Callback panics become
PanicError; Store/codec panics are outside this boundary.

**StatusFailed describes a failed call.** Inspect Result.Header.Completed/Failure
and reload after uncertain writes to determine execution lifetime. See the
[complete result handling table](docs/execution-semantics.md#failures-and-public-call-outcomes).

Interrupt(cause) exits with StatusInterrupted/ErrInterrupted and discards that
callback result, retaining its pending CallID. Accepted branch/input/inner-join
commits remain accepted. Reconcile the cause and Recover when appropriate.
Cancellation stops admission, cancels workers and waits for callbacks to return.
Set `Options.DrainTimeout` to detach unresponsive callbacks after a deadline and
return `ErrDrainTimeout` (zero waits indefinitely for cooperative exit; detached
workers still release shared `Limiter` permits only when they return).

## Concurrency and observation

MaxSteps defaults to 10,000 node starts. MaxConcurrency defaults to GOMAXPROCS and
bounds nodes and joins together. Admitted tasks and ready joins drain after a
node budget is exhausted. Reuse a Limiter across calls/runners/state types to
bound all node, Merge and Apply callbacks in one process:

```go
limiter, err := graph.NewLimiter(64)
if err != nil { return err }
options := graph.Options{MaxConcurrency: 8, Limiter: limiter}
```

Set `Options.MaxInvocations` to limit the number of invocation records retained
by one execution. Zero (the default) means unlimited; negative values are
rejected. The limit applies before static multi-target `To` and dynamic `FanOut`
create child invocations. It counts ready and waiting paths, group parents, and
joined, ended, or failed branches retained until their group settles. Existing
work can drain even when its current count is above a newly lowered limit.

If a transition would exceed the limit, none of its branches are cloned or
committed. The call returns nonterminal `StatusBudget` with the original node
and `CallID` still pending. Raise the limit on a later `Advance`, `Resume`, or
`Recover` call to retry; the callback may run again with the same
`CallID`, so its effects must follow the usual at-least-once rules. This limits
checkpoint invocation records, not the total tasks created over the run or
memory already used to construct a callback's transition.
`Result.BudgetReason` identifies whether `MaxSteps` or `MaxInvocations` blocked
progress; it is empty for other statuses. A rejected invocation-creating
transition reports `BudgetMaxInvocations`; otherwise step exhaustion reports
`BudgetMaxSteps` after admitted work drains.

Host applications still bound resident executions, waiting callers and memory.
Do not synchronously drive work requiring the permit held by the caller.

For example, with one shared permit, a Node, Merge or Apply that synchronously
calls another Runner with the same Limiter holds the permit while waiting for
work that cannot acquire it. Passing context lets cancellation end this wait;
it does not make the dependency progress without cancellation. Two permits can
serve this single nested call, but do not guarantee progress for arbitrary
dependency chains or concurrent nested calls. The
[runnable Limiter example](limiter_example_test.go) expresses a dependency as
graph edges so callbacks return and release their permits before successors run.

Observer/ObserverFunc deliver synchronous concurrent metadata. Observers must
return promptly; delivery panics are isolated. Finished does not mean committed:
Resolved reports committed/discarded/unknown per callback. OperationCommit
observes delta submission, `OperationAdvance` distinguishes a live-handle call
from checkpoint `OperationResume`, and `OperationDelete` observes single-run Store
deletion. Nil observation allocates no session or ledger.
The observe package provides a slog adapter; events contain no application state
or input bytes, but errors can contain application text.

`Graph.ExportMermaid` (the builder) returns `(string, error)` and rejects recursive mounts;
`Runner.ExportMermaid` returns its flattened topology as a string. Generated IDs
are deterministic and independent of node names, and labels are escaped.

## Examples and verification

- [Durable CLI](examples/durable): waiting and typed continuation across processes.
- [Effect receipts](examples/effects): effects, uncertain outcomes and replay.
- [Offline Team](examples/team): an injected `ModelAdapter` registry lets the
  Lead assign tasks to different model IDs; a Planner can recursively delegate,
  Workers aggregate partial results, and approval resumes after local file recovery.
  The default adapters are deterministic and make no external LLM calls. An
  optional DeepSeek Flash provider uses Chat Completions with JSON Output; a
  registry mode can combine DeepSeek and OpenAI Responses adapters.

```sh
go run ./examples/team start -db runs.db -run demo -tasks 2 -max-invocations 1
go run ./examples/team continue -db runs.db -run demo -max-invocations 8
go run ./examples/team resume -db runs.db -run demo -invocation iN -call cN -approved=true
```

DeepSeek is opt-in. Set `DEEPSEEK_API_KEY` in the environment, then pass
`-provider deepseek` to every `start`, `continue`, and `resume` command for that
run. DeepSeek Flash handles the Lead and all worker roles; role-specific prompts
and persisted model IDs keep the assignments explicit. The request timeout
defaults to `120s` and the maximum output is `4096` tokens per model call; both
can be changed with `-request-timeout` and `-max-tokens`.

```powershell
$env:DEEPSEEK_API_KEY = "your-api-key"
go run ./examples/team start -provider deepseek -db runs.db -run live-demo -tasks 2
go run ./examples/team resume -provider deepseek -db runs.db -run live-demo -invocation iN -call cN -approved=true
```

Each decoded provider response writes a JSON usage record to stderr with the
provider, model, role, RunID, CallID, and prompt/completion/total token counts.
It does not include prompts, model output, or the API key. Calls are at-least-once,
so replay may produce another usage record with the same CallID. CI and automated
tests use a local HTTP test server; a live smoke test is manual and requires a
valid key. A missing key is rejected before opening the checkpoint database.

For a mixed Team, use `-provider registry -config models.json`. `ModelID` is the
stable checkpoint value; `model` is the provider's API model name. Lead and
Planner choose only from `worker_model_ids`; `description` helps them match a
model to a task. The model name is required rather than defaulted, and keys stay
in provider-specific environment variables.

```json
{
  "lead_model_id": "openai/lead",
  "worker_model_ids": ["deepseek/research", "openai/planner"],
  "models": {
    "openai/lead": {
      "provider": "openai",
      "model": "<OpenAI API model name>",
      "description": "Delegates tasks"
    },
    "deepseek/research": {
      "provider": "deepseek",
      "model": "deepseek-flash",
      "description": "Fast research tasks"
    },
    "openai/planner": {
      "provider": "openai",
      "model": "<OpenAI API model name>",
      "description": "Planning and synthesis"
    }
  }
}
```

```powershell
$env:OPENAI_API_KEY = "your-openai-api-key"
$env:DEEPSEEK_API_KEY = "your-deepseek-api-key"
go run ./examples/team start -provider registry -config models.json -db runs.db -run mixed-demo -tasks 2
go run ./examples/team continue -provider registry -config models.json -db runs.db -run mixed-demo
go run ./examples/team resume -provider registry -config models.json -db runs.db -run mixed-demo -invocation iN -call cN -approved=true
```

Use the same registry configuration for `continue` and `resume`. Its DefinitionID
fingerprint covers the Lead, worker allow-list, model mappings, and descriptions;
changing those values rejects recovery. API keys and request limits are excluded
from the fingerprint. OpenAI calls use the Responses API with structured JSON
output; the shared `-max-tokens` limit maps to OpenAI `max_output_tokens` and
DeepSeek `max_tokens`.

`continue` recovers a run without submitting input, which lets a caller raise an
invocation limit after `StatusBudget`. `resume` remains the input path and
requires the original waiting invocation and CallID.

The example's provider-neutral `ModelAdapter` contract is in
`examples/team/graph.go`. Replace the offline registry with adapters that
normalize provider responses into text or structured task assignments. Model
IDs are stored in execution state; adapter instances are injected when building
the Runner and never enter checkpoints. Adapter calls receive `CallInfo` and
are synchronous, concurrent, and at-least-once, so real integrations must honor
context cancellation and reconcile effects with `RunID` and `CallID`.
Keep model IDs and their request/response meaning stable while runs are active;
change the example DefinitionID when adapter semantics become incompatible.

The example uses DefinitionID `team-model-adapters-v2` because its stored state
shape changed. Resume old example runs with the previous source version or use a
new run ID; the example does not migrate old state. Use the invocation and
CallID printed by `start`; do not replace them with the current waiting identity
after an uncertain resume result.

DeepSeek executions use DefinitionID `team-deepseek-flash-v1`; resume them with
`-provider deepseek` and the same model semantics. The offline default has a
different DefinitionID and intentionally cannot recover a DeepSeek checkpoint.

```sh
gofmt -w .
go test ./...
go test -race ./...
go vet ./...
go test -coverpkg=./... -coverprofile=coverage.out ./...
go run ./internal/coveragecheck -profile coverage.out
```

Race needs CGO and a C compiler. Prefer a temporary coverage path. CI covers
Windows/Linux and enforces at least 85% statement coverage per production
package. [Performance and graph-level benchmark guide](docs/performance.md) records
reproducible measurements and known trade-offs; it does not claim application-level
production capacity.

## Format-9 migration

Checkpoint format 9 enables unjoined dynamic `FanOut` (zero-branch groups end
their parent path immediately without allocating a group or Merge CallID;
single-branch and repeated-target unjoined groups persist and recover without a
Merge CallID) and enforces consistent recovery validation for branch targets
pointing to Joins.

Format 9 rejects format 8 and older checkpoints; there is no compatibility
runner or automatic migration. SQLite remains at schema 2 with no table layout
changes, so upgraded runtimes can create new format-9 runs in an existing
schema-2 database while active format-8 runs must be finished by their matching
runtime. The earlier migrations below are historical descriptions of their
respective formats.

## Format-8 migration

Replace raw `Transition` field literals and mutations with the control-flow
constructors. Wait now requires its first target; continuation Apply remains a
state-update handler. Rename `Branch.Timeout` and `ActivationBranch.Timeout` to
`EntryTimeout`. The override covers each attempt of the entry callback only and
clears on any successfully committed entry transition.

Format 8 rejects format 7 and older checkpoints; there is no compatibility runner
or automatic migration. Finish existing runs with their matching runtime and use
a new database for new executions. SQLite remains at schema 2, while activation
payloads use the renamed entry-timeout field. The earlier migrations below are
historical descriptions of their respective formats.

## Format-7 migration

Checkpoint branch metadata now lives in the ordered `ActivationGroup.Branches`
records. Each `ActivationBranch` stores its invocation ID, declared target,
failure message and timeout. `Invocation.BranchIndex` still identifies the
invocation's position in that group; `Invocation.Target`, `Invocation.Error`
and `Invocation.Timeout` have been removed. Update code that constructs or
inspects checkpoints and custom Stores.

Format 7 rejects format-6 and older checkpoints. Finish active runs with their
matching runtime and use a new database for new executions. SQLite schema 2
remains in use; activation-group payloads use the new record shape.

## Current API refinements

`To(state, target, moreTargets...)` requires at least one static target. Use
`ToTargets(state, targets)` for runtime-generated target slices; an empty slice
is rejected when the transition is applied. `Result.BudgetReason` distinguishes
step and invocation limits without changing checkpoint format. A JoinSpec must
choose either `Quorum` or `CanMerge`; the predicate runs zero-copy on live
state and must be strictly read-only, fast, and side-effect-free (perform state
mutations in `Merge`, which always receives fresh clones). `OperationAdvance` distinguishes a
live-handle `Advance` from checkpoint `Resume` in observer events.

## Format-6 migration

Merge callbacks now receive `(ctx, call, parentState, branches []BranchResult[S])`.
Update custom Merge signatures. Inspect individual branch outcomes via `b.OK()`,
`b.Failed()`, `b.Ended()`, `b.Resolved()`, `b.Pending()`, `b.Target`, `b.Node` and `b.Error`,
or use `BranchValues(branches)` to extract healthy states directly.

Format 6 rejects format-5 and older checkpoints; finish active runs with the
matching runtime and use a new database for new executions. SQLite schema 2 and
its stored record layout are unchanged.

## Format-5 migration

Merge callbacks now receive `(ctx, call, parentState, branchStates)`. Update
custom Merge signatures. Register a JoinSpec for each FanOut source. Convert
dynamic task lists to `FanOut(parent, graph.Branch[S]{Target, State}...)`, and
use `CompleteBranch(state)` to deliver results to the current activation group.
The current `To` signature and dynamic-slice helper are described under
[Current API refinements](#current-api-refinements).

Format 5 permits joined activations with zero or one child and allows more join
children than static outgoing edges. Format 4 checkpoints are rejected; finish
active runs with the matching runtime and use a new database for new runs.
SQLite schema 2 and its stored record layout are unchanged.

The earlier source and schema migrations are described below for projects
upgrading from previous releases.

Replace custom Store.CompareAndSwap with Commit and preserve delta atomicity and
ownership. Remove Store.DeleteMany implementations; repeated Delete calls are
not atomic as a batch. Replace Codec[S] with StateCodec[S]. JSON[S].Append/Unmarshal now
operate on S, not Checkpoint[S]; for complete checkpoint interchange instantiate
JSON[graph.Checkpoint[S]]. Add independent Merge commits to revision accounting
and replace OperationCompareAndSwap with OperationCommit. Handle the Builder
Mermaid error and Resume's ErrRunCompleted.

Formats 1/2/3 and SQLite schema 1 are rejected. Complete existing runs using the
old runtime and use a new database for format 4; there is no automatic migration.
See [CHANGELOG](CHANGELOG.md) for the complete source and semantic changes.

The execution-handle API is a separate source migration: use non-generic
`graph.Options`, pass Store as the explicit argument to Start/Resume/Recover, and
capture their `(execution, result, error)` returns. Read `result.Header` and
`result.Final`; call `execution.Checkpoint()` for a full snapshot or reuse the
handle with `execution.Advance(...)` for another in-process call. `Runner.Fork`
now returns `(checkpoint, error)` and no longer accepts Options: explicitly call
Recover to drive a persisted fork, or Resume to drive an in-memory fork. Custom
Store implementations must add `LoadHeader` and follow the current checkpoint
format and ownership contract.

Resume inputs now require `CallID`, obtained from the original waiting
invocation in `Pending()` or a checkpoint. Update every input producer, including
persisted application input records. Inputs without a matching CallID are
rejected with `ErrInvalidResumeInput`; there is no optional legacy mode.
Format 5 rejected format-4 checkpoints. The current checkpoint format and
migration boundary are described above.
