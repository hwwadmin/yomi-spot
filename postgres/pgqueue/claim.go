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
	_, err := e.q.run(ctx, sessionRef(r.Session), true, func(ctx context.Context, t *txqueue.Tx) error {
		c, found, err := t.Lookup(ctx, r)
		if err != nil {
			return err
		}
		if found {
			result, err = e.replay(ctx, t, c)
			return err
		}
		c = txqueue.Claim{Authority: r.Authority, RequestID: r.RequestID, Routes: r.Routes, Decision: task.NotApplied}
		result = task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}
		// 查证也持有池写锁。空决定封住迟到的原请求。
		if r.LookupOnly {
			return t.SaveClaim(ctx, c)
		}
		var invalid bool
		if err = t.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM "+t.Schema+".invalidations WHERE pool=$1 AND session_id=$2)", t.Key, txqueue.Key(r.Session)).Scan(&invalid); err != nil {
			return err
		}
		if invalid {
			c.Reason = task.GrantInvalid
			result.Reason = c.Reason
			return t.SaveClaim(ctx, c)
		}
		if r.Decide == nil || t.Allocation.RetryDelays == nil || len(r.Routes) == 0 {
			return errInvalid
		}
		i := slices.IndexFunc(t.Allocation.Grants, func(g task.Grant) bool { return g.Session == r.Session })
		if i < 0 {
			return txqueue.ErrStale
		}
		grant := t.Allocation.Grants[i]
		if grant.Version != r.GrantVersion || grant.CommandVersion != r.CommandVersion || !t.At.Before(grant.Allowance.ExpiresAt) || !t.At.Before(r.ValidUntil) {
			return txqueue.ErrStale
		}
		for _, route := range r.Routes {
			if !slices.Contains(grant.Allowance.Capacity.Routes, route) {
				return txqueue.ErrStale
			}
			if e.q.table != nil && e.q.mappings[route.Type].Load == nil {
				return errInvalid
			}
		}
		v, err := e.q.read(ctx, t, claimRows)
		if err != nil {
			return err
		}
		facts := v.facts(t, t.Allocation)
		p, err := r.Decide(facts)
		if err != nil {
			return err
		}
		if p.Version != t.Version || p.ValidUntil.IsZero() || p.ValidUntil.After(r.ValidUntil) || p.ValidUntil.After(grant.Allowance.ExpiresAt) || p.Limit != len(p.Ranges) || p.Limit > 1 {
			return txqueue.ErrStale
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
			if index < 0 || index >= int64(len(v.ready)) {
				return errInvalid
			}
			j := v.ready[index]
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
		if err = t.SaveClaim(ctx, c); err != nil {
			return err
		}
		if err = t.SaveControl(ctx, false); err != nil {
			return err
		}
		return t.Before(ctx, p.ValidUntil)
	})
	if err != nil {
		return unknown, err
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
	data, status, err := e.load(ctx, t, j)
	if err != nil {
		return nil, nil, err
	}
	switch status {
	case RowChanged:
		return nil, nil, txqueue.ErrChanged
	case InvalidRow:
		_, err := e.q.finalize(ctx, t, j, task.InvalidInput)
		return nil, nil, err
	case Loaded:
	default:
		return nil, nil, errInvalid
	}
	if j.PlanVersion.Epoch == 0 {
		j.RetryByCode = t.Allocation.RetryByCode
		j.PlanVersion, j.RetryDelays = t.Allocation.ID, t.Allocation.RetryDelays
	}
	j.Round = max(1, j.Round)
	j.Attempts++
	j.ActiveID = protocol.NewID()
	j.RetryAt = time.Time{}
	j.Progress = nil
	x := task.Execution{ID: task.ExecutionID{Session: s, TaskID: j.Reference.TaskID, AttemptID: j.ActiveID}, Route: j.Route, DedupKey: j.DedupKey, Deadline: j.Deadline, ExpiresAt: t.At.Add(e.q.lease), Token: []byte(protocol.NewID())}
	for i, p := range t.Progress {
		if p.Session == s && p.Route == j.Route {
			t.Progress[i].Sequence++
		}
	}
	if err = t.SaveJob(ctx, j); err != nil {
		return nil, nil, err
	}
	a := txqueue.Attempt{Round: j.Round, StartedAt: t.At, Execution: x, RowVersion: j.Version, Priority: j.Priority, ReadyAt: j.ReadyAt}
	if err = t.SaveAttempt(ctx, a); err != nil {
		return nil, nil, err
	}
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
