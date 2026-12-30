package execution

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/receipt"
	"github.com/hwwadmin/yomi-spot/internal/watch"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// ReturnForCapacity 仅在执行器内部流转，绝不提交给任务源。
const ReturnForCapacity task.Outcome = "return_for_capacity"

func (e *Executor) operation() (context.Context, context.CancelFunc) {
	e.mu.Lock()
	timeout := e.limits.CommitTimeout
	e.mu.Unlock()
	return context.WithTimeout(e.ctx, timeout)
}

func (e *Executor) process(j *job, r task.ClaimResult, c protocol.Command, closing bool) {
	defer func() { e.mu.Lock(); delete(e.jobs, j.key.RequestID); e.signal(); e.mu.Unlock() }()
	// 未知领取只查原请求，不附带路由、分配判断或新许可。
	for {
		if r.RequestID == j.key.RequestID {
			if (r.Decision == task.NotApplied || r.Decision == task.Lost) && r.Execution == nil {
				return
			}
			if r.Decision == task.Applied && r.Execution != nil && r.Execution.ID.Session == j.key.Session && r.Execution.ID.AttemptID != "" && r.Execution.ID.TaskID != "" {
				break
			}
		}
		if !wait(e.ctx, 20*time.Millisecond) {
			return
		}
		ctx, cancel := e.operation()
		r, _ = e.source.Claim(ctx, task.ClaimRequest{Authority: task.Authority{Session: j.key.Session}, RequestID: j.key.RequestID, LookupOnly: true})
		cancel()
	}
	x := *r.Execution
	e.mu.Lock()
	for _, other := range e.jobs {
		if other != j && other.x.ID == x.ID {
			e.mu.Unlock()
			return
		}
	}
	j.x = x
	allowed := e.enabled && !closing && !e.interrupted && !e.watchDown && e.command.Version == c.Version && time.Now().Before(c.Permit.ExpiresAt) && slices.Contains(c.Permit.Capacity.Routes, x.Route)
	j.stage = "running"
	ctx, cancel := context.WithCancel(e.ctx)
	j.cancel = cancel
	interval := e.limits.ProgressInterval
	commitBudget := min(e.renewBefore, e.limits.CommitTimeout)
	e.mu.Unlock()
	defer cancel()
	if expired(x.ExpiresAt) {
		e.emit("ownership_lost", x, "")
		return
	}
	if !allowed || r.Payload == nil {
		e.release(j, x)
		return
	}
	if expired(x.Deadline) {
		e.commit(j, task.Completion{Execution: x, Outcome: task.Failed, Cause: task.DeadlineExceeded})
		return
	}
	if !x.Deadline.IsZero() {
		var stop context.CancelFunc
		ctx, stop = context.WithDeadline(ctx, x.Deadline)
		defer stop()
	}
	if v, ok := e.source.(task.Revocations); ok {
		if !e.check(v, j) {
			return
		}
	}
	out := make(chan task.Completion, 1)
	original := x
	e.emit("started", original, "")
	go func() {
		report, stop := coalesceProgress(ctx, interval, e.reporter(j))
		result := e.handle(ctx, original, r.Payload.Input, report)
		stop()
		e.emit("handler_finished", original, result.Outcome)
		out <- result
	}()
	var done task.Completion
	var pending task.Renewal
	refresh := false
	renewer, canRenew := e.source.(task.Renewer)
	for {
		var timer <-chan time.Time
		if !x.ExpiresAt.IsZero() {
			delay := time.Until(x.ExpiresAt)
			if canRenew {
				if refresh {
					delay = 0
					refresh = false
				} else if pending.RequestID != "" {
					delay = min(delay, 20*time.Millisecond)
				} else if delay > e.renewBefore {
					delay -= e.renewBefore
				} else {
					delay /= 2
				}
			}
			timer = time.After(max(0, delay))
		}
		select {
		case done = <-out:
			out = nil
			// 接近租约边界时，先确认一次续租再提交。只在收到处理结果时触发，
			// 不并行执行续租和提交，未知续租仍使用原请求查证。
			if left := time.Until(x.ExpiresAt); canRenew && pending.RequestID == "" && ctx.Err() == nil && left > 0 && left <= commitBudget && done.Outcome != ReturnForCapacity {
				pending = task.Renewal{Execution: x, RequestID: protocol.NewID()}
				refresh = true
			}
		case <-ctx.Done():
			cancel()
			if out != nil {
				done = <-out
				out = nil
			}
		case <-timer:
			if expired(x.ExpiresAt) || !canRenew {
				e.emit("ownership_lost", x, "")
				cancel()
				if out != nil {
					<-out
				}
				return
			}
			if pending.RequestID == "" {
				pending = task.Renewal{Execution: x, RequestID: protocol.NewID()}
			}
			updated, d := e.renew(ctx, j, renewer, pending)
			if d == task.Lost {
				e.emit("ownership_lost", x, "")
				cancel()
				if out != nil {
					<-out
				}
				return
			}
			if d == task.Applied {
				x = updated
				pending = task.Renewal{}
			}
		}
		if out == nil && (pending.RequestID == "" || ctx.Err() != nil) {
			break
		}
	}
	e.mu.Lock()
	revoked, interrupted := j.revoked, e.interrupted
	e.mu.Unlock()
	if expired(x.ExpiresAt) || revoked == task.Revoked || pending.RequestID != "" {
		if revoked == task.Revoked || expired(x.ExpiresAt) {
			e.emit("ownership_lost", x, "")
		} else {
			e.emit("renew_unknown", x, "")
		}
		return
	}
	if interrupted || e.ctx.Err() != nil {
		e.release(j, x)
		return
	}
	done.Execution = x
	if revoked == task.CancelRequested {
		done = task.Completion{Execution: x, Outcome: task.Canceled}
	} else if expired(x.Deadline) {
		done = task.Completion{Execution: x, Outcome: task.Failed, Cause: task.DeadlineExceeded}
	} else if done.Outcome == ReturnForCapacity {
		e.mu.Lock()
		e.blocked = true
		e.stopClaimsLocked()
		e.mu.Unlock()
		e.release(j, x)
		return
	}
	e.commit(j, done)
}

func expired(t time.Time) bool { return !t.IsZero() && !time.Now().Before(t) }

func (e *Executor) renew(ctx context.Context, j *job, r task.Renewer, pending task.Renewal) (task.Execution, task.Decision) {
	x := pending.Execution
	e.mu.Lock()
	if j.revoked == task.Revoked || expired(x.ExpiresAt) {
		e.mu.Unlock()
		return x, task.Lost
	}
	j.renewal = pending.RequestID
	e.mu.Unlock()
	call, stop := context.WithDeadline(ctx, x.ExpiresAt)
	updated, d, err := r.Renew(call, pending)
	stop()
	if err != nil {
		e.emit("renew_error", x, "")
	}
	if d == task.Lost || expired(x.ExpiresAt) {
		return x, task.Lost
	}
	if d != task.Applied || updated.ID != x.ID || updated.Route != x.Route || !updated.ExpiresAt.After(x.ExpiresAt) {
		return x, task.Unknown
	}
	e.mu.Lock()
	j.x = updated
	j.renewal = ""
	e.mu.Unlock()
	return updated, task.Applied
}

var ErrProgressUnavailable = errors.New("worker progress temporarily unavailable")

func (e *Executor) reporter(j *job) func(context.Context, task.Progress) error {
	p, ok := e.source.(task.ProgressReporter)
	if !ok {
		return nil
	}
	return func(ctx context.Context, progress task.Progress) error {
		e.mu.Lock()
		x := j.x
		valid := e.jobs[j.key.RequestID] == j && j.stage == "running" && j.revoked == "" && !e.interrupted
		unavailable := j.renewal != "" || e.watchDown
		e.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if !valid || expired(x.ExpiresAt) {
			return context.Canceled
		}
		if unavailable {
			return ErrProgressUnavailable
		}
		return p.ReportProgress(ctx, x, progress)
	}
}

func (e *Executor) commit(j *job, result task.Completion) {
	resolver, ok := e.source.(task.Resolver)
	renewer, renewable := e.source.(task.Renewer)
	protect := ok && renewable && e.renewBefore > 0 && !result.Execution.ExpiresAt.IsZero()
	e.mu.Lock()
	// 只在原提交预算内发起补续，永久拒绝不能无限保活。
	renewUntil := time.Now().Add(e.limits.CommitTimeout)
	e.mu.Unlock()
	verify := false
	// 前两次快速查证，持续不可用时逐步退避。
	delay := 10 * time.Millisecond
	for {
		e.mu.Lock()
		j.stage = "commit"
		if verify {
			j.stage = "verify"
		}
		revoked := j.revoked
		timeout := e.limits.CommitTimeout
		e.mu.Unlock()
		if (!verify || !ok) && (revoked == task.Revoked || expired(result.Execution.ExpiresAt)) {
			if !verify {
				e.emit("ownership_lost", result.Execution, "")
			}
			return
		}
		// 提交和续租串行。给超时后的查证和续租留出窗口，不能让等待
		// 控制锁的提交独占整个租期。查证仍允许越过原租期确认已提交结果。
		if protect && !verify && time.Now().Before(renewUntil) {
			left := time.Until(result.Execution.ExpiresAt)
			timeout = min(timeout, left-min(e.renewBefore, left/2))
		}
		call, cancel := context.WithTimeout(e.ctx, timeout)
		var confirmed <-chan task.Outcome
		if e.Observe != nil {
			call, confirmed = receipt.Capture(call, result.Execution.ID)
		}
		var d task.Decision
		var err error
		if verify && ok {
			d, err = resolver.ResolveCommit(call, result.Execution.ID)
			if err != nil {
				e.emit("resolve_error", result.Execution, "")
			}
		} else {
			d, err = e.source.Commit(call, result)
			if err != nil {
				e.emit("commit_error", result.Execution, "")
			}
		}
		cancel()
		switch d {
		case task.Applied:
			var out task.Outcome
			select {
			case out = <-confirmed:
			default:
			}
			e.emit("committed", result.Execution, out)
			return
		case task.Lost:
			e.emit("ownership_lost", result.Execution, "")
			return
		case task.NotApplied:
			verify = false
			// 只在原提交明确未生效时续租。续租结果未知只能沿用同号、
			// 同凭据查证，禁止并发重提或凭本地时钟延长执行权。
			if protect && time.Now().Before(renewUntil) && time.Until(result.Execution.ExpiresAt) <= e.renewBefore {
				req := task.Renewal{Execution: result.Execution, RequestID: protocol.NewID()}
				for {
					x, decision := e.renew(e.ctx, j, renewer, req)
					if decision == task.Applied {
						result.Execution = x
						break
					}
					if decision == task.Lost {
						e.emit("ownership_lost", result.Execution, "")
						return
					}
					if !wait(e.ctx, 20*time.Millisecond) {
						return
					}
				}
			}
		default:
			if !verify {
				e.emit("commit_unknown", result.Execution, "")
			}
			verify = true
		}
		pause := max(20*time.Millisecond, delay)
		delay = min(time.Second, delay*2)
		if !result.Execution.ExpiresAt.IsZero() {
			left := time.Until(result.Execution.ExpiresAt)
			if protect && left > 0 && time.Now().Before(renewUntil) {
				// 短租约下固定退避也可能消耗掉留给查证的窗口。
				pause = min(pause, max(time.Millisecond, left/4))
			} else if !verify {
				pause = min(pause, max(0, left))
			}
		}
		if !wait(e.ctx, pause) {
			return
		}
	}
}

func (e *Executor) release(j *job, x task.Execution) {
	r, ok := e.source.(task.Releaser)
	e.mu.Lock()
	j.stage = "release"
	e.mu.Unlock()
	for !expired(x.ExpiresAt) {
		e.mu.Lock()
		revoked := j.revoked
		e.mu.Unlock()
		if revoked == task.Revoked {
			e.emit("ownership_lost", x, "")
			return
		}
		if ok {
			ctx, cancel := e.operation()
			d, err := r.Release(ctx, x)
			cancel()
			if err != nil {
				e.emit("release_error", x, "")
			}
			if d == task.Applied {
				e.emit("released", x, "")
				return
			}
			if d == task.Lost {
				e.emit("ownership_lost", x, "")
				return
			}
		} else if x.ExpiresAt.IsZero() {
			// 无租约也无归还能力时只能由任务源在会话退出时恢复。
			<-e.ctx.Done()
			return
		}
		e.mu.Lock()
		j.stage = "return"
		e.mu.Unlock()
		if !wait(e.ctx, 20*time.Millisecond) {
			return
		}
	}
}

func (e *Executor) revoke(j *job, reason task.Ownership) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if j.revoked != task.Revoked {
		j.revoked = reason
	}
	if j.cancel != nil {
		j.cancel()
	}
}

func (e *Executor) check(v task.Revocations, j *job) bool {
	for {
		e.mu.Lock()
		x := j.x
		e.mu.Unlock()
		call, cancel := e.operation()
		owned, err := v.CheckOwnership(call, x)
		cancel()
		if err == nil {
			switch owned {
			case task.Held:
				return true
			case task.CancelRequested, task.Revoked:
				e.revoke(j, owned)
				if owned == task.CancelRequested {
					e.commit(j, task.Completion{Execution: x, Outcome: task.Canceled})
				} else {
					e.emit("ownership_lost", x, "")
				}
				return false
			}
		}
		if expired(x.ExpiresAt) || !wait(e.ctx, 20*time.Millisecond) {
			return false
		}
	}
}

func (e *Executor) watch(v task.Revocations, id protocol.Session) {
	ctx := watch.WithGroup(e.ctx, &e.wg)
	for e.ctx.Err() == nil {
		ch, err := v.Watch(ctx, id)
		if err == nil && ch != nil {
			e.mu.Lock()
			e.watchDown = false
			e.mu.Unlock()
		listen:
			for {
				select {
				case <-e.ctx.Done():
					return
				case rev, ok := <-ch:
					if !ok {
						break listen
					}
					if rev.Reason != task.Revoked && rev.Reason != task.CancelRequested {
						continue
					}
					e.mu.Lock()
					for _, j := range e.jobs {
						if j.x.ID == rev.Execution && j.cancel != nil {
							if j.revoked != task.Revoked {
								j.revoked = rev.Reason
							}
							j.cancel()
						}
					}
					e.mu.Unlock()
				}
			}
		}
		e.mu.Lock()
		e.watchDown = true
		var active []*job
		for _, j := range e.jobs {
			if j.stage == "running" {
				active = append(active, j)
			}
		}
		e.mu.Unlock()
		for _, j := range active {
			e.mu.Lock()
			x := j.x
			e.mu.Unlock()
			call, cancel := e.operation()
			owned, err := v.CheckOwnership(call, x)
			cancel()
			if err != nil || owned != task.Held {
				if owned != task.CancelRequested {
					owned = task.Revoked
				}
				e.revoke(j, owned)
			}
		}
		if !wait(e.ctx, 20*time.Millisecond) {
			return
		}
	}
}
