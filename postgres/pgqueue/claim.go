package pgqueue

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func (e *executor) Claim(ctx context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	unknown := task.ClaimResult{RequestID: r.RequestID, Decision: task.Unknown}
	if r.RequestID == "" || r.Session.ID == "" {
		return unknown, errInvalid
	}
	var result task.ClaimResult
	ref := sessionRef(r.Session)
	if e.q.table != nil && e.q.table.Routing.Queue != ref {
		return unknown, txqueue.ErrScope
	}
	rejected := false
	stats := txqueue.Trace(ctx)
	_, err := e.q.db.RunClaim(ctx, ref, r, &e.q.lastAllocation, func(ctx context.Context, t *txqueue.Tx) error {
		rejected = false
		c, found, invalid, err := t.Lookup(ctx, r)
		if err != nil {
			return err
		}
		if found {
			t.Loading = true
			result, err = e.replay(ctx, t, c)
			return err
		}
		c = txqueue.Claim{Authority: r.Authority, RequestID: r.RequestID, Routes: r.Routes, Decision: task.NotApplied}
		result = task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}
		// 查证也持有与原请求相同的池或会话锁。空决定封住迟到的原请求。
		if r.LookupOnly {
			return t.SaveClaim(ctx, c)
		}
		reject := func(stale bool) error {
			rejected = stale
			c.Reason = task.GrantInvalid
			result.Reason = c.Reason
			return t.SaveClaim(ctx, c)
		}
		if t.Revoked {
			return reject(true)
		}
		if invalid {
			return reject(false)
		}
		if r.Decide == nil || t.Allocation.RetryDelays == nil || len(r.Routes) == 0 {
			return errInvalid
		}
		i := slices.IndexFunc(t.Allocation.Grants, func(g task.Grant) bool { return g.Session == r.Session })
		if i < 0 {
			return reject(true)
		}
		grant := t.Allocation.Grants[i]
		if grant.Version != r.GrantVersion || grant.CommandVersion != r.CommandVersion || !t.At.Before(grant.Allowance.ExpiresAt) || !t.At.Before(r.ValidUntil) {
			return reject(true)
		}
		for _, route := range r.Routes {
			if !slices.Contains(grant.Allowance.Capacity.Routes, route) {
				return txqueue.ErrStale
			}
			if e.q.table != nil && e.q.mappings[route.Type].Load == nil {
				return errInvalid
			}
		}
		start := time.Now()
		v, err := e.q.read(ctx, t, claimRows)
		stats.Read += time.Since(start)
		if err != nil {
			return err
		}
		start = time.Now()
		facts := v.facts(t, t.Allocation)
		p, err := r.Decide(facts)
		stats.Decide += time.Since(start)
		if err != nil {
			return err
		}
		if p.Version != t.Version || p.ValidUntil.IsZero() || p.ValidUntil.After(r.ValidUntil) || p.ValidUntil.After(grant.Allowance.ExpiresAt) || p.Limit != len(p.Ranges) || p.Limit > 1 {
			return txqueue.ErrStale
		}
		if t.Parallel && len(p.NextReservations) > 0 && !t.Mixed {
			return txqueue.ErrWholePool
		}
		c.Reason = p.Reason
		t.Reservations, t.Progress = p.NextReservations, facts.Progress
		if p.Limit == 1 {
			pick := p.Ranges[0]
			if pick.Count != 1 || pick.RangeIndex < 0 || pick.RangeIndex >= len(facts.Ready) || pick.Offset < 0 || pick.Offset >= facts.Ready[pick.RangeIndex].Count {
				return errInvalid
			}
			index := pick.Offset
			for _, group := range facts.Ready[:pick.RangeIndex] {
				index += group.Count
			}
			var j txqueue.Job
			if v.pick != nil {
				j, err = v.pick(ctx, index)
				if err != nil {
					return err
				}
			} else {
				if index < 0 || index >= int64(len(v.ready)) {
					return errInvalid
				}
				j = v.ready[index]
			}
			if !slices.Contains(r.Routes, j.Route) {
				return errInvalid
			}
			if !j.Deadline.IsZero() && j.Deadline.Before(p.ValidUntil) {
				p.ValidUntil = j.Deadline
			}
			result.Execution, result.Payload, err = e.start(ctx, t, r.Session, j)
			if err != nil {
				return err
			}
			c.TaskID = j.Reference.TaskID
			if result.Execution == nil {
				c.Reason = task.CandidateFinalized
			} else {
				c.Decision = task.Applied
				c.AttemptID = result.Execution.ID.AttemptID
				if result.Execution.ExpiresAt.Before(p.ValidUntil) {
					p.ValidUntil = result.Execution.ExpiresAt
				}
			}
		}
		result.Decision, result.Reason = c.Decision, c.Reason
		start = time.Now()
		defer func() { stats.Write += time.Since(start) }()
		if result.Execution != nil {
			if err = t.SaveStart(ctx, c, p.ValidUntil); err != nil {
				return err
			}
			if t.Parallel {
				return nil
			}
		} else if err = t.SaveClaim(ctx, c); err != nil {
			return err
		}
		// 空轮询仍需持久化原请求决定以便查证，无预留变化时跳过第二次控制行写入。
		if (result.Execution != nil && r.Session.Worker.Source == protocol.Resident) || !slices.Equal(facts.Reservations, t.Reservations) {
			if err = t.SaveControl(ctx, false); err != nil {
				return err
			}
		}
		return t.Before(ctx, p.ValidUntil)
	})
	if err != nil {
		return unknown, err
	}
	if rejected {
		return result, txqueue.ErrStale
	}
	if result.Execution != nil {
		(watchKey{e.q.db, ref}).notify(result.Execution.ID)
	}
	return result, nil
}

func (e *executor) load(ctx context.Context, t *txqueue.Tx, j txqueue.Job) ([]byte, LoadStatus, error) {
	if e.q.table != nil {
		m := e.q.mappings[j.Route.Type]
		if m.Load == nil {
			return nil, "", errInvalid
		}
		return m.Load(ctx, t.Tx, jobRow(j))
	}
	var data []byte
	err := t.QueryRowContext(ctx, "SELECT input FROM "+t.Schema+".jobs WHERE pool=$1 AND task_id=$2", t.Key, j.Reference.TaskID).Scan(&data)
	return data, Loaded, err
}

func (e *executor) start(ctx context.Context, t *txqueue.Tx, s protocol.Session, j txqueue.Job) (*task.Execution, *task.Payload, error) {
	original := j
	if j.PlanVersion.Epoch == 0 {
		j.RetryByCode = t.Allocation.RetryByCode
		j.PlanVersion, j.RetryDelays = t.Allocation.ID, t.Allocation.RetryDelays
	}
	j.Round = max(1, j.Round)
	j.Attempts++
	j.ActiveID = protocol.NewID()
	j.RetryAt = time.Time{}
	j.Progress = nil
	if t.Parallel {
		// 与 Finish 保持相同锁序。直接写入本次任务快照，省去占位行和第二次更新。
		// 并发领取导致的旧快照冲突在业务回调前重试。后续任一失败均回滚这笔写入。
		begin := time.Now()
		err := t.SaveJob(ctx, j)
		txqueue.Trace(ctx).Write += time.Since(begin)
		if err != nil {
			return nil, nil, err
		}
		t.Loading = true
	}
	start := time.Now()
	data, status, err := e.load(ctx, t, original)
	txqueue.Trace(ctx).Load += time.Since(start)
	if err != nil {
		return nil, nil, err
	}
	switch status {
	case RowChanged:
		return nil, nil, txqueue.ErrChanged
	case InvalidRow:
		if t.Parallel {
			txqueue.Trace(ctx).Fallback = "invalid_input"
			return nil, nil, txqueue.ErrWholePool
		}
		_, err := e.q.finalize(ctx, t, original, task.InvalidInput)
		return nil, nil, err
	case Loaded:
	default:
		return nil, nil, errInvalid
	}

	x := task.Execution{Attempt: j.Attempts, ID: task.ExecutionID{Session: s, TaskID: j.Reference.TaskID, AttemptID: j.ActiveID}, Route: j.Route, DedupKey: j.DedupKey, Deadline: j.Deadline, ExpiresAt: t.At.Add(e.q.lease), Token: []byte(protocol.NewID())}
	for i, p := range t.Progress {
		if p.Session == s && p.Route == j.Route {
			t.Progress[i].Sequence++
		}
	}

	a := txqueue.Attempt{Round: j.Round, StartedAt: t.At, Execution: x, RowVersion: j.Version, Priority: j.Priority, ReadyAt: j.ReadyAt}
	t.StageStart(j, a)
	return &x, &task.Payload{Input: data}, nil
}

func (e *executor) replay(ctx context.Context, t *txqueue.Tx, c txqueue.Claim) (task.ClaimResult, error) {
	result := task.ClaimResult{RequestID: c.RequestID, Decision: c.Decision, Reason: c.Reason, RetryAt: c.RetryAt}
	if c.Decision != task.Applied {
		return result, nil
	}
	id := task.ExecutionID{Session: c.Authority.Session, TaskID: c.TaskID, AttemptID: c.AttemptID}
	a, err := t.Attempt(ctx, id)
	if err != nil {
		return result, err
	}
	result.Decision = task.Lost
	if a.End != nil || !t.At.Before(a.Execution.ExpiresAt) {
		return result, nil
	}
	j, err := t.Job(ctx, id.TaskID)
	if err != nil {
		return result, err
	}
	if j.ActiveID != id.AttemptID {
		return result, txqueue.ErrStale
	}
	data, status, err := e.load(ctx, t, j)
	if err != nil {
		return result, err
	}
	switch status {
	case Loaded:
		result.Decision, result.Execution, result.Payload = task.Applied, &a.Execution, &task.Payload{Input: data}
		return result, t.Before(ctx, a.Execution.ExpiresAt)
	case RowChanged, InvalidRow:
		return result, abandon(ctx, t, a, txqueue.Lost)
	default:
		return result, errors.New("unknown load status")
	}
}
