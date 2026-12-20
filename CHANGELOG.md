# Changelog

## Unreleased

### Format 10 (breaking architecture upgrade)

- Bump `CheckpointFormatVersion` to `10` and remove legacy `json:"MachineID"`
  tags on `Checkpoint.DefinitionID`, `Header.DefinitionID`, and
  `Event.DefinitionID` (`observe.NewSlog` emits `definition_id` instead of
  `machine_id`).
- Dynamic continuation transitions: `Wait(state, continuation)` no longer takes
  static targets, `Continuation.Apply` / `Register*Continuation` return
  `(Transition[S], error)`, and `Invocation.Next` is removed.
- Zero-copy read-only `CanMerge` by default; remove `JoinSpec.CanMergeReadOnly`.
- Durable timers & retry policies: add `InvocationSleeping`, `WakeAt`, `Attempt`
  on `Invocation` and `ActivationGroup`, `Sleep`/`SleepUntil` (`ActionSleep`),
  `Result.NextWakeAt`, `Options.WaitForTimers`, `RetryPolicy` on `NodeSpec` and
  `JoinSpec`, and 1-based `CallInfo.Attempt`.
- Opportunistic group commit: add `Options.MaxCommitBatch` to coalesce ready
  fast-path worker completions into a single `Store.Commit`.
- Non-persisted streaming: add `CallInfo.Emit(ctx, kind, payload)`,
  `OperationEmit`, `Event.StreamKind`, and `Event.StreamPayload` (`observe.NewSlog`
  logs `stream_kind` without `StreamPayload`).
- Checkpoint migration & per-run locking: add `Config.Migrate` (runs before
  validation in `Recover`, `Resume`, and `Fork`) and `Options.Locker`
  (serialized per-run acquire/release with `context.WithoutCancel`).

### Added

- Add `MountSubgraph[P, C]` and `SubgraphAdapter[P, C]` to mount subgraphs
  with distinct state types via compile-time projection (`Extract`/`Inject`),
  preserving checkpoint format 9 and full support for `FanOut`, joins,
  continuations, `Return`, and `ExportMermaid`.
- Add `ErrConcurrentExecution` with non-blocking concurrent-use protection on
  `Execution` handles (`Advance`, `Checkpoint`, `Pending`).
- Add `ContinuationSpec`, `RegisterContinuationSpec`, and `JSONDecode` with
  optional per-attempt `Apply` timeout (`Timeout`).
- Add `JoinSpec.CanMergeReadOnly` to skip speculative `CanMerge` state cloning
  for read-only predicates while preserving fresh clones for `Merge`.
- Add `Options.DrainTimeout` and `ErrDrainTimeout` to detach unresponsive
  callbacks after a deadline (detached workers release `Limiter` permits only
  when their callback returns).
- Export `checkpoint.ValidateCheckpointHeader`, `checkpoint.ValidateChange`,
  `checkpoint.ValidateAdvance`, and `checkpoint.ValidName` for external
  `graph.Store[S]` implementations.
- Export `checkpoint/storetest` (moved from `internal/storetest`) so custom
  database adapters can run the shared Store contract suite.
- Add dynamic `FanOut` and `CompleteBranch` for zero-or-more tasks, nested task
  groups, ordered branch outcomes, and tolerant joins. Joins can run early with
  a quorum or predicate and prune unfinished branches; node and Merge
  callbacks plus dynamic branches support deadlines.
- Add live `Execution` handles for repeated advances, pending-wait inspection,
  recovery, and forks. Add resumable step and invocation budgets, interruption,
  shared callback limiting, and callback observation.
- Add an offline Team example with nested delegation and SQLite approval
  recovery. Its optional registry combines DeepSeek Chat Completions and OpenAI
  Responses adapters using stable model IDs; its routing fingerprint rejects
  recovery after incompatible registry changes. Offline remains the default.
  Credentials stay in provider-specific environment variables, and automated
  provider tests use local HTTP servers.

### Performance and architecture

- Enable in-place fast commit paths for durable (`store != nil`) `FanOut` and
  `Join` transitions, bypassing `candidateWorkspace` collection and diffing
  while keeping `live` unmutated on commit errors.
- Skip redundant full `Checkpoint.Clone` in durable `Resume` when `Store.Load`
  already returns an owned checkpoint.
- Track incremental `joinedCount` for O(1) `Quorum` evaluation, add index
  hysteresis in `live` (`>8` build, `<=2` drop), switch scheduler `running`
  keys to `{id, isJoin}` for O(1) lookups, and lazily index `observation.Session`
  pending callbacks.
- Run serial root nodes through the shared task and commit paths. The driver still
  executes tasks synchronously when no concurrent work can be dispatched.

- Store compiled outgoing edges in one slice and build name indices during graph
  compilation. The Runner uses the compiled indices directly.

- Adapt graph execution runtime to modern processor cache hierarchies and data-oriented design (DOD):
  - Transition graph topology to a Compressed Sparse Row (CSR) vector layout with contiguous slices (`Nodes`, `Edges`, `Joins`, `Continuations`) and compile-time resolved edge indices (`TargetNodeIndex`, `TargetJoinIndex`).
  - Implement static small ID lookup tables (`AllocID`) to eliminate per-step ID string formatting heap allocations.
  - Implement direct fast commit (`commitFast`) for linear and fan-out paths across in-memory and durable stores (`store != nil`), bypassing full workspace cloning and diffing.
  - Add synchronous driver execution fast-path for non-concurrent steps, deferring worker channel and pool allocations.
  - Compact `InvocationStatus` into an ordered `uint8` enum with branchless evaluation arithmetic.
  - Optimize memory store with pre-sorted binary-search slices, speeding up recovery and warm advance scaling.

### API and execution changes

| Previous Go name | New Go name |
| --- | --- |
| `graph.Node[S]` | `graph.NodeFunc[S]` |
| `graph.Merge[S]` | `graph.MergeFunc[S]` |
| `JoinSpec.From` | `JoinSpec.FanOutSource` |
| `Config.MachineID`, `Header.MachineID`, `Checkpoint.MachineID`, `Event.MachineID` | `DefinitionID` on each type |
| Internal `Machine[S]` | `CompiledGraph[S]` |
| Internal `CompiledNode.JoinIndex` | `CompiledNode.FanOutJoinIndex` |
| Internal `CompiledEdge.NodeIndex`, `CompiledEdge.JoinIndex` | `CompiledEdge.TargetNodeIndex`, `CompiledEdge.TargetJoinIndex` |

Use the new Go names with the same definition ID values when upgrading. The
checkpoint JSON key remains `MachineID` and the SQLite column remains
`machine_id`. Checkpoint format 9 and SQLite schema 2 are now in use (format 9
rejects format 8 and earlier checkpoints, while existing schema-2 databases can
create new format-9 runs without schema changes).

- Support unjoined dynamic `FanOut` (zero branches end the parent path immediately
  without creating a group or reserving IDs; one or more branches and repeated
  targets recover without a Merge `CallID`, and recovery validation enforces Join
  branch-target invariants across joined and unjoined groups).
- Bump `CheckpointFormatVersion` to 9 (rejects format 8 and earlier). SQLite
  remains on schema 2 so existing databases can host new format-9 runs while old
  format-8 runs continue to be handled by the prior runtime.
- Separate scheduler decisions from callback preparation, worker lifecycle, and
  checkpoint submission inside the executor. Public APIs, checkpoint format 8,
  callback ordering and recovery contracts remain unchanged.
- Seal Transition fields and require construction through control-flow helpers.
  Wait now requires its first target; continuation Apply remains state-only.
- Rename Branch.Timeout and ActivationBranch.Timeout to EntryTimeout. It covers
  each attempt of the entry callback only and clears atomically on every accepted
  successful entry transition, including waiting and nested fan-out. Rejected entry
  outcomes (including branch clone failures, budget exhaustion, and commit conflicts)
  retain the override and CallID for replay.
- Advance rejects all terminal handles consistently, with or without a Store.
  Recover validates loaded positions before returning a handle, including when
  cancellation occurs after Load. Pending zero-child activations are valid recovery
  and clone-only fork positions.
- Preserve nested FailGroup causes on the parent's outer activation branch,
  including recovery and rejected-commit replay. Invocation budgets now count the
  entire retained live execution, rather than only the touched candidate records.
- Document concurrent Store calls and persisted error/stack metadata. SQLite's
  state codec does not encode or encrypt metadata.
- `Merge` receives the cloned parent state and ordered `[]BranchResult[S]`,
  including successful, ended, failed, and pending branch outcomes.
- `Start`, `Resume`, and `Recover` return a live execution handle, per-call
  result, and error. `Options` is non-generic, Store is passed explicitly, and
  full checkpoints are materialized through the handle.
- Change `Runner.Fork` to return a cloned active checkpoint without executing
  callbacks or emitting execution events. It optionally persists the copy; use
  Recover or Resume to drive it. Fork no longer accepts execution Options or
  returns an execution Result.
- `To` now requires its first target; runtime-generated target slices use
  `ToTargets`. `Result.BudgetReason` distinguishes step and invocation limits,
  and `OperationAdvance` distinguishes live-handle advances from checkpoint
  resumes. `CanMerge` and `Quorum` are exclusive; `CanMerge` receives cloned
  state copies, and predicate panics follow the join failure policy.
- Stores use revision-checked delta commits and expose `LoadHeader`; checkpoint
  state codecs encode application state only. `Store.DeleteMany` was removed.
- Resume inputs require the original waiting `CallID`. A mismatch is rejected
  before any continuation is applied; accepted inputs still commit individually.

### Removed / Breaking

- Remove built-in `checkpoint/sqlite` and the `modernc.org/sqlite` dependency so
  `go.mod` has zero third-party dependencies. Applications supply their own
  `graph.Store[S]` implementation for production databases; `examples/` and
  tests now use the zero-dependency stdlib `internal/filestore` (and stdlib JSON
  ledger in `examples/effects`).
- Upgrade `go.mod` to Go `1.27.5`.

### Compatibility

- Checkpoint format 9 rejects format 8 and earlier. There is no automatic
  checkpoint migration or compatibility runner. Finish active format-8 runs with
  their matching runtime.
- The minimum supported Go version is 1.27.5. The module has zero third-party
  dependencies.
- This source tree contains unreleased API and execution changes. See the
  [README migration notes](README.md#format-9-migration) before upgrading from
  an earlier checkout. See the [performance guide](docs/performance.md) for
  benchmark methodology and measured trade-offs.
