package executor

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/afterlune/luneGraph/internal/limit"
	"github.com/afterlune/luneGraph/internal/model"
	"github.com/afterlune/luneGraph/internal/observation"
)

func (r *Runner[S]) driveLive(ctx context.Context, l *live[S], opts Options, obs *observation.Session, store Store[S]) (Result[S], error) {
	workerLimit := limit.Capacity(opts.Limiter, opts.MaxConcurrency)
	var pool *workerPool[S]
	var running map[runningKey]context.CancelFunc
	runningNodes := uint64(0)
	var pendingResults []workResult[S]
	var prepared map[string]workerTask[S]
	detached := false
	defer func() {
		for _, cancel := range running {
			cancel()
		}
		if pool != nil {
			if detached {
				pool.detach()
			} else {
				pool.close()
			}
		}
	}()
	var budgetReason BudgetReason
	drain := func() error {
		for _, item := range pendingResults {
			if l.valid(item.ref) {
				l.enqueue(item.ref)
			}
		}
		pendingResults = nil
		for _, cancel := range running {
			cancel()
		}
		if len(running) == 0 {
			return nil
		}
		if opts.DrainTimeout <= 0 {
			for len(running) > 0 {
				out := <-pool.results
				delete(running, out.ref.key())
				if l.valid(out.ref) {
					l.enqueue(out.ref)
				}
			}
			runningNodes = 0
			return nil
		}
		timer := time.NewTimer(opts.DrainTimeout)
		defer timer.Stop()
		for len(running) > 0 {
			select {
			case out := <-pool.results:
				delete(running, out.ref.key())
				if l.valid(out.ref) {
					l.enqueue(out.ref)
				}
			case <-timer.C:
				for key := range running {
					ref := taskRef{id: key.id, isJoin: key.isJoin}
					if l.valid(ref) {
						l.enqueue(ref)
					}
				}
				clear(running)
				runningNodes = 0
				detached = true
				return ErrDrainTimeout
			}
		}
		runningNodes = 0
		return nil
	}
	finish := func(status Status, err error) (Result[S], error) {
		drainErr := drain()
		if drainErr != nil {
			err = errors.Join(err, drainErr)
			if status != StatusCancelled && status != StatusInterrupted && status != StatusFailed {
				status = StatusFailed
			}
		}
		if status == StatusInterrupted && ctx.Err() != nil {
			status = StatusCancelled
			err = errors.Join(ctx.Err(), drainErr)
		}
		var result Result[S]
		var copyErr error
		if status == StatusBudget {
			result, copyErr = r.resultFromLiveWithBudget(l, budgetReason)
		} else {
			result, copyErr = r.resultFromLive(l, status)
		}
		if err == nil {
			err = copyErr
		}
		return result, err
	}
	l.failureOverride = opts.FailureOverride
	used := 0
	cursor := l.header.ScheduleCursor
	reserved := false
	defer func() {
		if reserved {
			limit.Release(opts.Limiter)
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return finish(StatusCancelled, err)
		}
		if l.hasSleeping() {
			l.wakeDue(time.Now().UTC())
		}
		var immediateResult workResult[S]
		immediate := false
		blocked := false
		for len(running) < workerLimit && len(pendingResults) == 0 {
			if uint64(len(running)) >= math.MaxUint64-l.header.Revision && len(running) > 0 {
				break
			}
			ref, ok := l.next(used < opts.MaxSteps && runningNodes < math.MaxUint64-l.header.Steps, running)
			if !ok {
				break
			}
			if lg, _, ok := l.group(ref.id, ref.slot); ref.isJoin && ok && lg.group.JoinNode == "" {
				outcome := r.commitResult(ctx, l, workResult[S]{ref: ref}, opts.MaxInvocations, cursor, store, obs, prepared)
				if err := outcome.CommitErr; err != nil {
					l.enqueue(ref)
					return finish(errorStatus(err), err)
				}
				if outcome.TerminalErr != nil {
					return finish(StatusFailed, outcome.TerminalErr)
				}
				if l.header.Completed {
					return finish(statusOf(l.header, l.readyNodes, false), nil)
				}
				reconcileTasks(l, prepared, running)
				continue
			}
			if l.header.Revision == math.MaxUint64 || (!ref.isJoin && l.header.Steps == math.MaxUint64) {
				l.enqueue(ref)
				return finish(StatusFailed, ErrExecutionLimit)
			}

			var task workerTask[S]
			var err error
			// Ready join inputs cannot change while this activation is pending.
			// Reuse admission-blocked inputs rather than cloning on every result.
			if ref.isJoin {
				var cached bool
				task, cached = prepared[ref.id]
				if !cached {
					if reserved {
						limit.Release(opts.Limiter)
						reserved = false
					}
					task, err = r.prepareTask(ctx, l, ref, obs)
					if err != nil {
						l.enqueue(ref)
						return finish(errorStatus(err), err)
					}
					if !task.ready {
						if lg, _, ok := l.group(ref.id, ref.slot); ok {
							lg.joinEnqueued = false
						}
						continue
					}
					if task.preflightErr != nil {
						immediateResult = workResult[S]{ref: ref, callID: task.call.CallID, err: task.preflightErr}
						immediate = true
						break
					}
					if prepared == nil {
						prepared = make(map[string]workerTask[S])
					}
					prepared[ref.id] = task
				}
			}
			if !reserved && !limit.TryAcquire(opts.Limiter) {
				l.enqueue(ref)
				blocked = true
				break
			}
			reserved = false
			if !ref.isJoin {
				task, err = r.prepareTask(ctx, l, ref, obs)
				if err != nil {
					limit.Release(opts.Limiter)
					l.enqueue(ref)
					return finish(errorStatus(err), err)
				}
			}
			if err := ctx.Err(); err != nil {
				limit.Release(opts.Limiter)
				l.enqueue(ref)
				return finish(StatusCancelled, err)
			}

			// When no other task is running and no concurrent task can be dispatched,
			// execute directly on the driver to avoid worker pool channel and context overhead.
			if opts.DrainTimeout <= 0 && len(running) == 0 && len(pendingResults) == 0 && (workerLimit == 1 || (l.joinQueue.len() == 0 && (l.nodeQueue.len() == 0 || (!ref.isJoin && used+1 >= opts.MaxSteps)))) {
				task.call.Step = l.header.Steps
				task.revision = l.header.Revision
				if ref.isJoin && prepared != nil {
					delete(prepared, ref.id)
				}
				if !ref.isJoin {
					used++
					cursor = invocationNumber(ref.id)
				}
				if task.timeout > 0 {
					var cancel context.CancelFunc
					task.ctx, cancel = context.WithTimeout(ctx, task.timeout)
					immediateResult = r.executeTask(task)
					cancel()
				} else {
					task.ctx = ctx
					immediateResult = r.executeTask(task)
				}
				limit.Release(opts.Limiter)
				immediate = true
				break
			}

			var nodeCtx context.Context
			var cancel context.CancelFunc
			if task.timeout > 0 {
				nodeCtx, cancel = context.WithTimeout(ctx, task.timeout)
			} else {
				nodeCtx, cancel = context.WithCancel(ctx)
			}
			task.ctx = nodeCtx
			task.call.Step = l.header.Steps
			task.revision = l.header.Revision
			delete(prepared, ref.id)
			if running == nil {
				running = make(map[runningKey]context.CancelFunc, workerLimit)
			}
			running[ref.key()] = cancel
			if !ref.isJoin {
				runningNodes++
				used++
				cursor = invocationNumber(ref.id)
			}
			if pool == nil {
				pool = &workerPool[S]{runner: r, limiter: opts.Limiter, capacity: workerLimit}
			}
			pool.dispatch(task, len(running))
		}
		if len(running) == 0 && len(pendingResults) == 0 && !blocked && !immediate {
			if l.hasReadyNode() && (l.header.Steps == math.MaxUint64 || l.header.Revision == math.MaxUint64) {
				return finish(StatusFailed, ErrExecutionLimit)
			}
			if l.header.Completed {
				return finish(statusOf(l.header, l.readyNodes, false), nil)
			}
			if nextWake := l.nextWakeAt(); nextWake != nil {
				if opts.WaitForTimers {
					wait := time.Until(*nextWake)
					if wait > 0 {
						timer := time.NewTimer(wait)
						select {
						case <-ctx.Done():
							timer.Stop()
							return finish(StatusCancelled, ctx.Err())
						case <-timer.C:
						}
					}
					continue
				}
				return finish(StatusWaiting, nil)
			}
			if !l.hasReadyNode() && len(l.groups) > 0 && l.waitingInvocations == 0 {
				return finish(StatusFailed, invalidCheckpoint("unresolved execution has no runnable work"))
			}
			status := statusOf(l.header, l.readyNodes, used >= opts.MaxSteps)
			if status == StatusBudget {
				budgetReason = BudgetMaxSteps
			}
			return finish(status, nil)
		}
		var slots chan<- struct{}
		if blocked {
			slots = limit.AcquireChan(opts.Limiter)
		}
		var out workResult[S]
		if immediate {
			out = immediateResult
		} else if len(pendingResults) > 0 {
			out = pendingResults[0]
			pendingResults[0] = workResult[S]{}
			pendingResults = pendingResults[1:]
			if len(pendingResults) == 0 {
				pendingResults = nil
			}
		} else {
			var results <-chan workResult[S]
			if pool != nil {
				results = pool.results
			}
			select {
			case slots <- struct{}{}:
				reserved = true
				continue
			case <-ctx.Done():
				return finish(StatusCancelled, ctx.Err())
			case out = <-results:
			}
			running[out.ref.key()]()
			delete(running, out.ref.key())
			if !out.ref.isJoin {
				runningNodes--
			}
		}
		if err := ctx.Err(); err != nil {
			if l.valid(out.ref) {
				l.enqueue(out.ref)
			}
			return finish(StatusCancelled, err)
		}
		callID := out.callID
		if !l.valid(out.ref) {
			obs.DiscardCallback(ctx, callID)
			continue
		}
		if opts.MaxCommitBatch > 1 && pool != nil && l.header.Revision < math.MaxUint64 {
			if firstPlan, ok := r.planFastBatch(l, out); ok {
				plans := make([]batchPlan[S], 1, opts.MaxCommitBatch)
				plans[0] = firstPlan
				neededIDs := uint64(0)
				if firstPlan.needsCallID {
					neededIDs = 1
				}
				seenInv := map[string]struct{}{firstPlan.invID: {}}
			drainBatch:
				for len(plans) < opts.MaxCommitBatch {
					select {
					case next := <-pool.results:
						running[next.ref.key()]()
						delete(running, next.ref.key())
						if !next.ref.isJoin {
							runningNodes--
						}
						if !l.valid(next.ref) {
							obs.DiscardCallback(ctx, next.callID)
							continue
						}
						if _, dup := seenInv[next.ref.id]; !next.ref.isJoin && dup {
							pendingResults = append(pendingResults, next)
							continue
						}
						plan, batchable := r.planFastBatch(l, next)
						if !batchable {
							pendingResults = append(pendingResults, next)
							continue
						}
						extraID := uint64(0)
						if plan.needsCallID {
							extraID = 1
						}
						if uint64(len(plans)+1) > math.MaxUint64-l.header.Steps || neededIDs+extraID > math.MaxUint64-l.header.NextID {
							pendingResults = append(pendingResults, next)
							break drainBatch
						}
						seenInv[plan.invID] = struct{}{}
						neededIDs += extraID
						plans = append(plans, plan)
					default:
						break drainBatch
					}
				}
				if len(plans) > 1 {
					for i := range plans {
						obs.SelectCallback(plans[i].callID)
					}
					if err := r.commitFastBatch(ctx, l, plans, cursor, store, obs, prepared); err != nil {
						for i := range plans {
							l.enqueue(plans[i].ref)
						}
						return finish(errorStatus(err), err)
					}
					reconcileTasks(l, prepared, running)
					continue
				}
			}
		}
		obs.SelectCallback(callID)
		if isCallbackInterruption(out.err) {
			l.enqueue(out.ref)
			return finish(StatusInterrupted, out.err)
		}
		outcome := r.commitResult(ctx, l, out, opts.MaxInvocations, cursor, store, obs, prepared)
		if err := outcome.CommitErr; err != nil {
			l.enqueue(out.ref)
			if errors.Is(err, errInvocationBudget) {
				obs.ResolveSelected(ctx, model.OutcomeDiscarded, l.header.Revision, err)
				budgetReason = BudgetMaxInvocations
				return finish(StatusBudget, nil)
			}
			return finish(errorStatus(err), err)
		}
		reconcileTasks(l, prepared, running)
		if outcome.TerminalErr != nil {
			return finish(StatusFailed, outcome.TerminalErr)
		}
		if l.header.Completed {
			return finish(statusOf(l.header, l.readyNodes, false), nil)
		}
	}
}
