package pgqueue

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"math"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/receipt"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/task"
)

func digest(data []byte) string {
	d := sha256.Sum256(data)
	return hex.EncodeToString(d[:])
}

func complete(j *txqueue.Job, now time.Time, out task.Outcome, cause task.FailureCause, code string) {
	j.Terminal = &txqueue.Terminal{RowVersion: j.Version, AttemptID: j.ActiveID, Outcome: out, Cause: cause, ReasonCode: code}
	j.RetryAt = time.Time{}
	if j.ResultRetention > 0 {
		j.ResultUntil = now.Add(j.ResultRetention)
	}
	if j.DedupRetention > 0 {
		j.DedupUntil = now.Add(j.DedupRetention)
	}
}

// 仅确认的处理器失败消耗预算。失权、无效数据和取消不推进退避。
func decideResult(j txqueue.Job, c task.Completion, now time.Time) TableResult[[]byte] {
	r := TableResult[[]byte]{AttemptID: j.ActiveID, Outcome: c.Outcome, HandlerOutcome: c.Outcome, Cause: c.Cause, ReasonCode: c.ReasonCode, FailureCount: j.FailureCount}
	switch {
	case j.Cancel:
		r.Outcome, r.Cause = task.Canceled, ""
	case !j.Deadline.IsZero() && !now.Before(j.Deadline):
		r.Outcome, r.Cause = task.Failed, task.DeadlineExceeded
	case c.Cause != "":
		r.Outcome = task.Failed
		if c.Cause == task.InvalidInput {
			r.HandlerOutcome = ""
		}
	case c.Outcome == task.Succeeded:
		if j.MaxOutputBytes > 0 && int64(len(c.Output)) > j.MaxOutputBytes {
			r.Outcome, r.Cause = task.Failed, task.InvalidOutput
		} else {
			r.Output = c.Output
		}
	case c.Outcome == task.Retryable || c.Outcome == task.Failed:
		r.FailureCount++
		delays := j.RetryDelays
		if custom, ok := j.RetryByCode[c.ReasonCode]; ok {
			delays = custom
		}
		if c.Outcome == task.Retryable && j.FailureCount < len(delays) {
			r.RetryAt = now.Add(delays[j.FailureCount])
			if !j.Deadline.IsZero() && !r.RetryAt.Before(j.Deadline) {
				r.Outcome, r.Cause, r.RetryAt = task.Failed, task.DeadlineExceeded, time.Time{}
			}
		} else {
			r.Outcome = task.Failed
		}
	}
	return r
}

func applyWrite(j *txqueue.Job, r TableResult[[]byte], w WriteResult, now time.Time) error {
	switch w {
	case Written:
		j.FailureCount, j.RetryAt = r.FailureCount, r.RetryAt
		if r.Outcome != task.Retryable {
			complete(j, now, r.Outcome, r.Cause, r.ReasonCode)
		}
	case AlreadyDone:
		complete(j, now, task.Succeeded, "", "")
	case RowCanceled:
		complete(j, now, task.Canceled, "", "")
	case Superseded:
	// 同一业务操作的新行版本仍可进入候选，不落旧输出。
	default:
		return errInvalid
	}
	return nil
}

// 只有 Written 可以发布业务变更。其余明确裁决回滚回调内的写入，保留外层
// 事务的授权检查和任务决定。错误由调用方回滚整笔事务或过期维护的单行保存点。
func finishRow(ctx context.Context, t *txqueue.Tx, write func() (WriteResult, error)) (WriteResult, error) {
	if _, err := t.ExecContext(ctx, "SAVEPOINT spot_finish"); err != nil {
		return "", err
	}
	w, err := write()
	if err != nil {
		return "", err
	}
	if w != Written {
		if _, err = t.ExecContext(ctx, "ROLLBACK TO SAVEPOINT spot_finish"); err != nil {
			return "", err
		}
	}
	_, err = t.ExecContext(ctx, "RELEASE SAVEPOINT spot_finish")
	return w, err
}

func (e *executor) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	switch c.Outcome {
	case task.Succeeded, task.Retryable, task.Failed, task.Canceled:
	default:
		return task.Unknown, errInvalid
	}
	key := digest([]byte(txqueue.Key([]any{c.Outcome, c.Cause, c.ReasonCode, digest(c.Output)})))
	x := c.Execution
	d := task.Unknown
	var confirmed task.Outcome
	_, err := e.q.execution(ctx, x.ID, txqueue.SubmitResult, func(ctx context.Context, t *txqueue.Tx) error {
		d = task.Lost
		a, ok, err := authorized(ctx, t, x)
		if err != nil || !ok {
			return err
		}
		if a.End != nil {
			if a.End.Reason == txqueue.Submitted {
				if a.End.ContentID != key {
					return txqueue.ErrConflict
				}
				d, confirmed = task.Applied, a.End.Outcome
			}
			return nil
		}
		if !t.At.Before(a.Execution.ExpiresAt) {
			return nil
		}
		j, err := t.Job(ctx, x.ID.TaskID)
		if err != nil {
			return err
		}
		if j.ActiveID != x.ID.AttemptID || j.Version != a.RowVersion {
			return txqueue.ErrStale
		}
		r := decideResult(j, c, t.At)
		if e.q.table != nil {
			if r.Outcome == task.Retryable {
				step := e.q.table.RetryPriorityStep
				r.NextPriority = max(j.Priority, math.MinInt+step) - step
			}
			r.Execution = &ExecutionInfo{Worker: a.Execution.ID.Session.Worker, Attempt: a.Execution.Attempt, StartedAt: a.StartedAt, DecidedAt: t.At}
		}
		w := Written
		if e.q.table != nil && j.Cancel {
			// 取消事务已经由宿主写入领域状态，不再调用 Finish 覆盖新版本。
			w = RowCanceled
		} else if e.q.table != nil {
			m := e.q.mappings[j.Route.Type]
			if m.Finish == nil {
				return errInvalid
			}
			w, err = finishRow(ctx, t, func() (WriteResult, error) {
				return m.Finish(ctx, t.Tx, jobRow(j), r)
			})
			if err != nil {
				return err
			}
		} else if r.Outcome == task.Succeeded {
			var expiry any
			if j.ResultRetention > 0 {
				expiry = t.At.Add(j.ResultRetention)
			}
			if _, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".jobs SET output=$3,result_expires_at=$4 WHERE pool=$1 AND task_id=$2", t.Key, x.ID.TaskID, r.Output, expiry); err != nil {
				return err
			}
		}
		if err = applyWrite(&j, r, w, t.At); err != nil {
			return err
		}
		j.ActiveID = ""
		end := txqueue.AttemptEnd{Reason: txqueue.Lost, FailureCount: j.FailureCount}
		if w == Written {
			d, confirmed = task.Applied, r.Outcome
			end.ReasonCode = r.ReasonCode
			end.Reason, end.ContentID, end.Outcome, end.Cause, end.RetryAt = txqueue.Submitted, key, r.Outcome, r.Cause, r.RetryAt
		}
		a.End = &end
		if err = t.SaveJob(ctx, j); err != nil {
			return err
		}
		if err = t.SaveAttempt(ctx, a); err != nil {
			return err
		}
		return t.Before(ctx, a.Execution.ExpiresAt)
	})
	if errors.Is(err, txqueue.ErrConflict) {
		return task.Lost, err
	}
	if err != nil {
		return task.Unknown, err
	}
	if d == task.Applied {
		receipt.Confirm(ctx, x.ID, confirmed)
	}
	return d, nil
}

func authorized(ctx context.Context, t *txqueue.Tx, x task.Execution) (txqueue.Attempt, bool, error) {
	a, err := t.Attempt(ctx, x.ID)
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, txqueue.ErrScope) {
		return a, false, nil
	}
	return a, err == nil && len(x.Token) > 0 && bytes.Equal(a.Execution.Token, x.Token), err
}

func (e *executor) ResolveCommit(ctx context.Context, id task.ExecutionID) (task.Decision, error) {
	d := task.Lost
	var confirmed task.Outcome
	// 取任务行锁等候正在提交的事务退出，先查历史决定。
	_, err := e.q.execution(ctx, id, txqueue.ResolveResult, func(ctx context.Context, t *txqueue.Tx) error {
		a, err := t.Attempt(ctx, id)
		if err != nil {
			return err
		}
		d = task.Lost
		if a.End != nil && a.End.Reason == txqueue.Submitted {
			d, confirmed = task.Applied, a.End.Outcome
		}
		if a.End == nil && t.At.Before(a.Execution.ExpiresAt) {
			d = task.NotApplied
		}
		return nil
	})
	if err != nil {
		return task.Unknown, err
	}
	if d == task.Applied {
		receipt.Confirm(ctx, id, confirmed)
	}
	return d, nil
}
