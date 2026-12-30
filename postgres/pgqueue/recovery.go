package pgqueue

import (
	"context"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/watch"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func (e *executor) Renew(ctx context.Context, r task.Renewal) (task.Execution, task.Decision, error) {
	if r.RequestID == "" {
		return task.Execution{}, task.Unknown, errInvalid
	}
	var x task.Execution
	_, err := e.q.execution(ctx, r.Execution.ID, txqueue.RenewLease, func(ctx context.Context, t *txqueue.Tx) error {
		x = task.Execution{}
		a, ok, err := authorized(ctx, t, r.Execution)
		if err != nil || !ok || a.End != nil || !t.At.Before(a.Execution.ExpiresAt) {
			return err
		}
		prior := a.Execution.ExpiresAt
		if a.LastRenewalID != r.RequestID {
			if !prior.Equal(r.Execution.ExpiresAt) {
				return nil
			}
			a.LastRenewalID = r.RequestID
			if next := t.At.Add(e.q.lease); next.After(prior) {
				a.Execution.ExpiresAt = next
			}
			if err = t.SaveAttempt(ctx, a); err != nil {
				return err
			}
		}
		x = a.Execution
		return t.Before(ctx, prior)
	})
	if err != nil {
		return task.Execution{}, task.Unknown, err
	}
	if x.ID.AttemptID == "" {
		return x, task.Lost, nil
	}
	return x, task.Applied, nil
}

func abandon(ctx context.Context, t *txqueue.Tx, a txqueue.Attempt, why txqueue.EndReason) error {
	j, err := t.Job(ctx, a.Execution.ID.TaskID)
	if err != nil {
		return err
	}
	if j.ActiveID != a.Execution.ID.AttemptID {
		return txqueue.ErrStale
	}
	if j.Cancel {
		complete(&j, t.At, task.Canceled, "", "")
	}
	j.ActiveID = ""
	j.Progress = nil
	a.End = &txqueue.AttemptEnd{Reason: why, FailureCount: j.FailureCount}
	if err = t.SaveJob(ctx, j); err != nil {
		return err
	}
	return t.SaveAttempt(ctx, a)
}

func (e *executor) Release(ctx context.Context, x task.Execution) (task.Decision, error) {
	d := task.Lost
	_, err := e.q.execution(ctx, x.ID, txqueue.UpdateAttempt, func(ctx context.Context, t *txqueue.Tx) error {
		d = task.Lost
		a, ok, err := authorized(ctx, t, x)
		if err != nil || !ok {
			return err
		}
		if a.End != nil {
			if a.End.Reason == txqueue.Released {
				d = task.Applied
			}
			return nil
		}
		if !t.At.Before(a.Execution.ExpiresAt) {
			return nil
		}
		if err = abandon(ctx, t, a, txqueue.Released); err != nil {
			return err
		}
		d = task.Applied
		return t.Before(ctx, a.Execution.ExpiresAt)
	})
	if err != nil {
		return task.Unknown, err
	}
	return d, nil
}

func (q *queue) Active(ctx context.Context, s protocol.Session) (ids []task.ExecutionID, err error) {
	_, err = q.run(ctx, sessionRef(s), false, func(ctx context.Context, t *txqueue.Tx) error {
		list, err := t.ActiveFor(ctx, s)
		if err != nil {
			return err
		}
		for _, a := range list {
			if a.Execution.ID.Session == s && t.At.Before(a.Execution.ExpiresAt) {
				ids = append(ids, a.Execution.ID)
			}
		}
		return nil
	})
	return
}

func ActiveAttempt(ctx context.Context, b Binding, ref task.Reference) (id string, active bool, err error) {
	mgr, err := OpenTableManager(ctx, b, ref.Queue)
	if err != nil {
		return "", false, err
	}
	info, err := mgr.Inspect(ctx, ref.TaskID)
	if err != nil || info.Active == nil {
		return "", false, err
	}
	return info.Active.ID.AttemptID, true, nil
}

func (q *queue) Recover(ctx context.Context, r task.Invalidation) error {
	if r.NotificationID == "" || r.Session.ID == "" {
		return errInvalid
	}
	_, err := q.run(ctx, sessionRef(r.Session), true, func(ctx context.Context, t *txqueue.Tx) error {
		var session string
		err := t.QueryRowContext(ctx, "INSERT INTO "+t.Schema+`.invalidations(pool,notification,session_id) VALUES($1,$2,$3)
 ON CONFLICT(pool,notification) DO UPDATE SET notification=excluded.notification RETURNING session_id`, t.Key, r.NotificationID, txqueue.Key(r.Session)).Scan(&session)
		if err != nil {
			return err
		}
		if session != txqueue.Key(r.Session) {
			return txqueue.ErrConflict
		}
		list, err := t.ActiveFor(ctx, r.Session)
		if err != nil {
			return err
		}
		for _, a := range list {
			if a.Execution.ID.Session == r.Session {
				if err = abandon(ctx, t, a, txqueue.Lost); err != nil {
					return err
				}
			}
		}
		return nil
	})
	return err
}

func (q *queue) finalize(ctx context.Context, t *txqueue.Tx, j txqueue.Job, cause task.FailureCause) (bool, error) {
	if j.ActiveID != "" || j.Terminal != nil {
		return false, txqueue.ErrStale
	}
	r := TableResult[[]byte]{Outcome: task.Failed, Cause: cause, FailureCount: j.FailureCount}
	w := Written
	var err error
	if q.table != nil {
		w, err = finishRow(ctx, t, func() (WriteResult, error) {
			if cause == task.DeadlineExceeded {
				if q.finalizers[j.Route.Type].expire == nil {
					return "", errInvalid
				}
				return q.finalizers[j.Route.Type].expire(ctx, t.Tx, jobRow(j), j.FailureCount)
			}
			return q.mappings[j.Route.Type].Finish(ctx, t.Tx, jobRow(j), r)
		})
		if err != nil {
			return false, err
		}
	}
	if err = applyWrite(&j, r, w, t.At); err != nil {
		return false, err
	}
	return w == Written, t.SaveJob(ctx, j)
}

func (q *queue) Maintain(ctx context.Context, ref protocol.QueueRef, limit int) (task.MaintenanceReport, error) {
	var report task.MaintenanceReport
	if limit <= 0 {
		return report, errInvalid
	}
	var partial error
	_, err := q.run(ctx, ref, true, func(ctx context.Context, t *txqueue.Tx) error {
		report, partial = task.MaintenanceReport{}, nil
		// 空领清理只处理已过保护期的行，独立于业务回调预算。批次满时继续，
		// 每轮最多清理 4096 条，不让积压长期挤占执行权恢复。
		for left := 4096; left > 0; {
			batch := min(left, max(256, limit))
			res, err := t.ExecContext(ctx, "DELETE FROM "+t.Schema+".claims WHERE ctid IN (SELECT ctid FROM "+t.Schema+".claims WHERE pool=$1 AND prune_after<=$2 ORDER BY prune_after LIMIT $3)", t.Key, t.At, batch)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			report.PrunedClaims += int(n)
			if n < int64(batch) {
				break
			}
			left -= batch
		}
		if q.table == nil {
			res, err := t.ExecContext(ctx, "UPDATE "+t.Schema+".jobs SET output=NULL,result_expires_at=NULL WHERE ctid IN (SELECT ctid FROM "+t.Schema+".jobs WHERE pool=$1 AND terminal AND result_expires_at<=$2 ORDER BY result_expires_at LIMIT $3 FOR UPDATE SKIP LOCKED)", t.Key, t.At, min(256, limit))
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			report.PrunedResults = int(n)
		}
		list, err := t.Active(ctx)
		if err != nil {
			return err
		}
		for _, a := range list {
			if t.At.Before(a.Execution.ExpiresAt) {
				continue
			}
			if err = abandon(ctx, t, a, txqueue.Lost); err != nil {
				return err
			}
			report.Reclaimed++
			if report.Reclaimed == limit {
				return nil
			}
		}
		v, err := q.read(ctx, t, expireRows)
		if err != nil {
			return err
		}
		for _, j := range v.expired {
			// 业务写回失败仅回滚这一行，其他行仍可终结。事务级冲突必须整笔重试。
			if _, err = t.ExecContext(ctx, "SAVEPOINT expire_row"); err != nil {
				return err
			}
			done, err := q.finalize(ctx, t, j, task.DeadlineExceeded)
			if err != nil {
				if txqueue.Retryable(err) {
					return err
				}
				partial = errors.Join(partial, err)
				if _, err = t.ExecContext(ctx, "ROLLBACK TO SAVEPOINT expire_row"); err != nil {
					return err
				}
			} else if done {
				report.Expired++
			}
			if _, err = t.ExecContext(ctx, "RELEASE SAVEPOINT expire_row"); err != nil {
				return err
			}
			if report.Reclaimed+report.Expired == limit {
				break
			}
		}
		return nil
	})
	if err != nil {
		return task.MaintenanceReport{}, err
	}
	return report, partial
}

func (s *executor) CheckOwnership(ctx context.Context, x task.Execution) (task.Ownership, error) {
	status := task.Revoked
	_, err := s.q.execution(ctx, x.ID, txqueue.Observe, func(ctx context.Context, t *txqueue.Tx) error {
		a, ok, err := authorized(ctx, t, x)
		if err != nil || !ok || a.End != nil || !t.At.Before(a.Execution.ExpiresAt) {
			return err
		}
		j, err := t.Job(ctx, x.ID.TaskID)
		if err != nil {
			return err
		}
		status = task.Held
		if j.Cancel {
			status = task.CancelRequested
		}
		return nil
	})
	if err != nil {
		return task.OwnershipUnknown, err
	}
	return status, nil
}

func (s *executor) ReportProgress(ctx context.Context, x task.Execution, p task.Progress) error {
	if len(p.Stage) > 64 || p.Completed < 0 || p.Total < 0 || p.Total > 0 && p.Completed > p.Total {
		return errInvalid
	}
	_, err := s.q.execution(ctx, x.ID, txqueue.UpdateAttempt, func(ctx context.Context, t *txqueue.Tx) error {
		a, ok, err := authorized(ctx, t, x)
		if err != nil {
			return err
		}
		if !ok || a.End != nil || !t.At.Before(a.Execution.ExpiresAt) {
			return txqueue.ErrStale
		}
		j, err := t.Job(ctx, x.ID.TaskID)
		if err != nil {
			return err
		}
		if j.Cancel || j.ActiveID != x.ID.AttemptID {
			return txqueue.ErrStale
		}
		j.Progress = &p
		if err = t.SaveJob(ctx, j); err != nil {
			return err
		}
		return t.Before(ctx, a.Execution.ExpiresAt)
	})
	return err
}

func (s *executor) Watch(ctx context.Context, id protocol.Session) (<-chan task.Revocation, error) {
	if id.Scope != s.q.Scope() || id.ID == "" || s.q.table != nil && s.q.table.Routing.Queue != sessionRef(id) {
		return nil, txqueue.ErrScope
	}
	key := watchKey{s.q.db, sessionRef(id)}
	batch, leave := key.join(id)
	ch := make(chan task.Revocation)
	watch.Go(ctx, func() {
		defer close(ch)
		defer leave()
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		last := map[task.ExecutionID]task.Ownership{}
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			next, err := batch.poll(ctx, key, id)
			if err != nil {
				return
			}
			for k := range last {
				if next[k] == "" {
					next[k] = task.Revoked
				}
			}
			for k, v := range next {
				if v != task.Held && v != last[k] {
					select {
					case ch <- task.Revocation{Execution: k, Reason: v}:
					case <-ctx.Done():
						return
					}
				}
				if v == task.Revoked {
					delete(next, k)
				}
			}
			last = next
		}
	})
	return ch, nil
}
