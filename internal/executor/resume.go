package executor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"

	"github.com/afterlune/luneGraph/internal/model"
	"github.com/afterlune/luneGraph/internal/observation"
)

func migrationChange[S any](before, after Checkpoint[S]) Change[S] {
	c := after.Change()
	c.Header.Revision = before.Revision + 1
	if before.DefinitionID != after.DefinitionID {
		c.ExpectedDefinitionID = before.DefinitionID
	}
	if c.Header.Completed {
		c.UpsertInvocations = nil
		c.UpsertGroups = nil
		return c
	}
	if len(before.Invocations) > 0 {
		keep := make(map[string]struct{}, len(after.Invocations))
		for _, inv := range after.Invocations {
			keep[inv.ID] = struct{}{}
		}
		for _, inv := range before.Invocations {
			if _, ok := keep[inv.ID]; !ok {
				c.DeleteInvocations = append(c.DeleteInvocations, inv.ID)
			}
		}
	}
	if len(before.Groups) > 0 {
		keep := make(map[string]struct{}, len(after.Groups))
		for _, g := range after.Groups {
			keep[g.ID] = struct{}{}
		}
		for _, g := range before.Groups {
			if _, ok := keep[g.ID]; !ok {
				c.DeleteGroups = append(c.DeleteGroups, g.ID)
			}
		}
	}
	return c
}

func (r *Runner[S]) migrateAndPersist(ctx context.Context, before Checkpoint[S], store Store[S]) (Checkpoint[S], error) {
	if r.migrate == nil {
		if err := r.validateCheckpoint(before); err != nil {
			return before, err
		}
		return before, nil
	}
	candidate, err := before.Clone(r.clone)
	if err != nil {
		return before, fmt.Errorf("clone checkpoint for migration: %w", err)
	}
	migrated, changed, err := r.migrateCheckpoint(candidate)
	if err != nil {
		return before, err
	}
	if !changed {
		if err := r.validateCheckpoint(before); err != nil {
			return before, err
		}
		return before, nil
	}
	if migrated.RunID != before.RunID {
		return before, invalidCheckpoint("migration cannot change run ID")
	}
	if migrated.Revision != before.Revision {
		return before, invalidCheckpoint("migration must preserve revision")
	}
	if err := r.validateCheckpoint(migrated); err != nil {
		return before, err
	}
	if store != nil && !before.Completed {
		if before.Revision == math.MaxUint64 {
			return before, ErrExecutionLimit
		}
		c := migrationChange(before, migrated)
		if err := store.Commit(ctx, before.Revision, c); err != nil {
			return before, err
		}
		migrated.Revision = c.Header.Revision
	}
	return migrated, nil
}

func (r *Runner[S]) migrateCheckpoint(cp Checkpoint[S]) (out Checkpoint[S], changed bool, err error) {
	if r.migrate == nil {
		return cp, false, nil
	}
	defer func() {
		if value := recover(); value != nil {
			out = Checkpoint[S]{}
			changed = false
			err = &PanicError{Callback: "migrate", Value: value, Stack: debug.Stack()}
		}
	}()
	return r.migrate(cp)
}

// Resume applies inputs to waiting invocations and advances a saved execution.
// Resume opens a new live execution from checkpoint. When store is non-nil, it
// loads authoritative state and rejects a stale checkpoint revision.
func (r *Runner[S]) Resume(ctx context.Context, checkpoint Checkpoint[S], inputs []ResumeInput, store Store[S], opts Options) (execution *Execution[S], result Result[S], retErr error) {
	if ctx == nil {
		return nil, Result[S]{Status: StatusFailed}, errors.New("context must not be nil")
	}
	if r == nil {
		return nil, Result[S]{Status: StatusFailed}, errors.New("runner is nil")
	}
	obs := observation.New(opts.Observer, r.definitionID, checkpoint.RunID)
	if obs != nil {
		span := obs.Begin(ctx, model.Event{Operation: model.OperationResume, Revision: checkpoint.Revision})
		defer func() {
			if result.Status != "" {
				obs.DiscardPending(ctx, retErr)
				span.End(ctx, model.Event{Revision: result.Header.Revision, Status: result.Status, Err: retErr})
			}
		}()
	}
	var err error
	if opts, err = normalizeOptions(opts); err != nil {
		return nil, Result[S]{Status: StatusFailed}, err
	}
	if err = ctx.Err(); err != nil {
		result, resultErr := r.resultFromCheckpoint(checkpoint, StatusCancelled)
		return nil, result, errors.Join(err, resultErr)
	}
	if !validName(checkpoint.RunID) {
		result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
		return nil, result, errors.Join(invalidCheckpoint("invalid resume reference"), resultErr)
	}
	release, lockErr := acquireRunLock(ctx, opts.Locker, checkpoint.RunID)
	if lockErr != nil {
		result, resultErr := r.resultFromCheckpoint(checkpoint, errorStatus(lockErr))
		return nil, result, errors.Join(lockErr, resultErr)
	}
	if release != nil {
		defer func() {
			if relErr := release(context.WithoutCancel(ctx)); relErr != nil {
				retErr = errors.Join(retErr, relErr)
			}
		}()
	}
	activeStore := observation.WrapStore(store, obs)
	var owned Checkpoint[S]
	if activeStore != nil {
		if checkpoint.Revision == 0 || (r.migrate == nil && (checkpoint.DefinitionID != r.definitionID || checkpoint.FormatVersion != CheckpointFormatVersion)) {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(invalidCheckpoint("invalid resume reference"), resultErr)
		}
		latest, loadErr := activeStore.Load(ctx, checkpoint.RunID)
		if loadErr != nil {
			result, resultErr := r.resultFromCheckpoint(checkpoint, errorStatus(loadErr))
			return nil, result, errors.Join(loadErr, resultErr)
		}
		if latest.DefinitionID != checkpoint.DefinitionID || latest.Revision != checkpoint.Revision || latest.RunID != checkpoint.RunID {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(ErrConflict, resultErr)
		}
		migrated, migrateErr := r.migrateAndPersist(ctx, latest, activeStore)
		if migrateErr != nil {
			result, resultErr := r.resultFromCheckpoint(latest, errorStatus(migrateErr))
			return nil, result, errors.Join(migrateErr, resultErr)
		}
		if migrated.Completed {
			result, resultErr := r.resultFromCheckpoint(migrated, StatusFailed)
			return nil, result, errors.Join(ErrRunCompleted, resultErr)
		}
		owned = migrated
	} else if r.migrate != nil {
		cloned, cloneErr := checkpoint.Clone(r.clone)
		if cloneErr != nil {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(fmt.Errorf("clone resume checkpoint: %w", cloneErr), resultErr)
		}
		migrated, changed, migrateErr := r.migrateCheckpoint(cloned)
		if migrateErr != nil {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(migrateErr, resultErr)
		}
		if !changed {
			if valErr := r.validateCheckpoint(checkpoint); valErr != nil {
				result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
				return nil, result, errors.Join(valErr, resultErr)
			}
			if checkpoint.Completed {
				result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
				return nil, result, errors.Join(ErrRunCompleted, resultErr)
			}
			owned, err = checkpoint.Clone(r.clone)
			if err != nil {
				result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
				return nil, result, errors.Join(fmt.Errorf("clone resume checkpoint: %w", err), resultErr)
			}
		} else {
			if valErr := r.validateCheckpoint(migrated); valErr != nil {
				result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
				return nil, result, errors.Join(valErr, resultErr)
			}
			if migrated.Completed {
				result, resultErr := r.resultFromCheckpoint(migrated, StatusFailed)
				return nil, result, errors.Join(ErrRunCompleted, resultErr)
			}
			owned = migrated
		}
	} else {
		if valErr := r.validateCheckpoint(checkpoint); valErr != nil {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(valErr, resultErr)
		}
		if checkpoint.Completed {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(ErrRunCompleted, resultErr)
		}
		cloned, cloneErr := checkpoint.Clone(r.clone)
		if cloneErr != nil {
			result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
			return nil, result, errors.Join(fmt.Errorf("clone resume checkpoint: %w", cloneErr), resultErr)
		}
		owned = cloned
	}
	execution = &Execution[S]{runner: r, store: store}
	l := initLive(&execution.liveVal, owned, r)
	execution.live = l
	result, retErr = r.advanceLive(ctx, l, inputs, opts, activeStore, obs)
	return execution, result, retErr
}

// resumeValidated advances a loaded active checkpoint without reading the Store again.
func (r *Runner[S]) advanceLive(ctx context.Context, l *live[S], inputs []ResumeInput, opts Options, store Store[S], obs *observation.Session) (Result[S], error) {
	l.failureOverride = opts.FailureOverride
	if len(inputs) > 0 && l.header.Revision == math.MaxUint64 {
		return r.resultFromLiveWithErr(l, StatusFailed, ErrExecutionLimit)
	}
	type decoded struct {
		id    string
		value any
	}
	decodedInputs := make([]decoded, 0, len(inputs))
	seen := make(map[string]bool)
	for _, input := range inputs {
		if seen[input.InvocationID] {
			return r.resultFromLiveWithErr(l, StatusFailed, fmt.Errorf("%w: duplicate input for %q", ErrInvalidResumeInput, input.InvocationID))
		}
		seen[input.InvocationID] = true
		inv, ok := l.getInvocation(input.InvocationID)
		if !ok || inv.Status != InvocationWaiting {
			return r.resultFromLiveWithErr(l, StatusFailed, fmt.Errorf("%w: invocation %q is not waiting", ErrInvalidResumeInput, input.InvocationID))
		}
		if input.CallID == "" || input.CallID != inv.CallID {
			return r.resultFromLiveWithErr(l, StatusFailed, fmt.Errorf("%w: waiting call does not match invocation %q", ErrInvalidResumeInput, input.InvocationID))
		}
		value, err := r.observedDecode(ctx, obs, l.header.Revision, inv, input.Payload)
		if err != nil {
			return r.resultFromLiveWithErr(l, StatusWaiting, fmt.Errorf("decode input for %q: %w", inv.ID, err))
		}
		decodedInputs = append(decodedInputs, decoded{inv.ID, value})
	}
	for _, input := range decodedInputs {
		if l.header.Revision == math.MaxUint64 {
			return r.resultFromLiveWithErr(l, StatusFailed, ErrExecutionLimit)
		}
		inv, ok := l.getInvocation(input.id)
		if !ok || inv.Status != InvocationWaiting {
			continue
		}
		state, err := r.cloneState(inv.State, inv.ID)
		if err != nil {
			return r.resultFromLiveWithErr(l, StatusFailed, fmt.Errorf("clone waiting state: %w", err))
		}
		call := CallInfo{RunID: l.header.RunID, InvocationID: inv.ID, CallID: inv.CallID, Node: inv.Node, Step: l.header.Steps, BranchIndex: inv.BranchIndex, Attempt: inv.Attempt + 1}
		if obs != nil {
			model.AttachEmitter(&call, obs)
		}
		transition, err := r.limitedApply(ctx, opts.Limiter, obs, l.header.Revision, call, inv, state, input.value)
		if cancelled := ctx.Err(); cancelled != nil {
			return r.resultFromLiveWithErr(l, StatusCancelled, cancelled)
		}
		if isCallbackInterruption(err) {
			status := StatusInterrupted
			if ctx.Err() != nil {
				status = StatusCancelled
				err = ctx.Err()
			}
			return r.resultFromLiveWithErr(l, status, err)
		}
		out := workResult[S]{ref: taskRef{id: inv.ID}, transition: transition, err: err}
		candidate, buildErr := r.resultChange(l, out, opts.MaxInvocations)
		if buildErr != nil {
			if errors.Is(buildErr, errInvocationBudget) {
				obs.ResolveSelected(ctx, model.OutcomeDiscarded, l.header.Revision, buildErr)
				return r.resultFromLiveWithBudget(l, BudgetMaxInvocations)
			}
			return r.resultFromLiveWithErr(l, errorStatus(buildErr), buildErr)
		}
		c := candidate.Change
		c.Header.Steps = l.header.Steps
		if err := r.submit(ctx, l, c, store, obs); err != nil {
			return r.resultFromLiveWithErr(l, errorStatus(err), err)
		}
		if terminalErr := candidate.TerminalErr; terminalErr != nil {
			return r.resultFromLiveWithErr(l, StatusFailed, terminalErr)
		}
	}
	if l.header.Completed {
		return r.resultFromLiveWithErr(l, statusOf(l.header, l.readyNodes, false), nil)
	}
	return r.driveLive(ctx, l, opts, obs, store)
}
