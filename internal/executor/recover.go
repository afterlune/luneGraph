package executor

import (
	"context"
	"errors"

	"github.com/afterlune/luneGraph/internal/model"
	"github.com/afterlune/luneGraph/internal/observation"
)

// Recover loads the latest checkpoint for runID and advances it. It returns a
// live handle with this call's Result. A terminal run is returned without
// callbacks or another revision. Failed terminals return ErrRunFailed; inputs
// return ErrRunCompleted.
// Loaded positions are validated before exposing a handle, even if cancellation
// occurs after Load. Invalid positions return ErrInvalidCheckpoint and no handle.
func (r *Runner[S]) Recover(ctx context.Context, runID string, inputs []ResumeInput, store Store[S], opts Options) (execution *Execution[S], result Result[S], retErr error) {
	if ctx == nil {
		return nil, Result[S]{Status: StatusFailed}, errors.New("context must not be nil")
	}
	if r == nil {
		return nil, Result[S]{Status: StatusFailed}, errors.New("runner is nil")
	}
	obs := observation.New(opts.Observer, r.definitionID, runID)
	if obs != nil {
		span := obs.Begin(ctx, model.Event{Operation: model.OperationRecover})
		defer func() {
			if result.Status != "" {
				obs.DiscardPending(ctx, retErr)
				span.End(ctx, model.Event{Revision: result.Header.Revision, Status: result.Status, Err: retErr})
			}
		}()
	}
	if !validName(runID) {
		return nil, Result[S]{Status: StatusFailed}, errors.New("run ID must be non-empty and have no surrounding whitespace")
	}
	var err error
	if opts, err = normalizeOptions(opts); err != nil {
		return nil, Result[S]{Status: StatusFailed}, err
	}
	if store == nil {
		return nil, Result[S]{Status: StatusFailed}, errors.New("store is required for recovery")
	}
	if err = ctx.Err(); err != nil {
		return nil, Result[S]{Status: StatusCancelled}, err
	}
	release, lockErr := acquireRunLock(ctx, opts.Locker, runID)
	if lockErr != nil {
		return nil, Result[S]{Status: errorStatus(lockErr)}, lockErr
	}
	if release != nil {
		defer func() {
			if relErr := release(context.WithoutCancel(ctx)); relErr != nil {
				retErr = errors.Join(retErr, relErr)
			}
		}()
	}
	activeStore := observation.WrapStore(store, obs)
	checkpoint, err := activeStore.Load(ctx, runID)
	if err != nil {
		return nil, Result[S]{Status: errorStatus(err)}, err
	}
	if checkpoint.RunID != runID {
		result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
		return nil, result, errors.Join(invalidCheckpoint("loaded run ID does not match requested run"), resultErr)
	}
	checkpoint, err = r.migrateCheckpoint(checkpoint)
	if err != nil {
		result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
		return nil, result, errors.Join(err, resultErr)
	}
	if err = r.validateCheckpoint(checkpoint); err != nil {
		result, resultErr := r.resultFromCheckpoint(checkpoint, StatusFailed)
		return nil, result, errors.Join(err, resultErr)
	}
	execution = &Execution[S]{runner: r, store: store}
	l := initLive(&execution.liveVal, checkpoint, r)
	execution.live = l
	if err = ctx.Err(); err != nil {
		result, retErr = r.resultFromLiveWithErr(l, StatusCancelled, err)
		return execution, result, retErr
	}
	if checkpoint.Completed {
		if len(inputs) != 0 {
			result, retErr = r.resultFromLiveWithErr(l, StatusFailed, ErrRunCompleted)
			return execution, result, retErr
		}
		if failure := recoveredFailure(checkpoint); failure != nil {
			result, retErr = r.resultFromLiveWithErr(l, StatusFailed, failure)
			return execution, result, retErr
		}
		status := statusOf(l.header, 0, false)
		result, retErr = r.resultFromLiveWithErr(l, status, nil)
		return execution, result, retErr
	}
	result, retErr = r.advanceLive(ctx, l, inputs, opts, activeStore, obs)
	return execution, result, retErr
}
