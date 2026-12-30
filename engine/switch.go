package engine

import (
	"context"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func covers(c PoolConfig, types []protocol.TaskType) bool {
	for _, typ := range types {
		if !slices.ContainsFunc(c.Routing.Routes, func(r protocol.Route) bool { return r.Type == typ }) {
			return false
		}
		if c.Spot != nil && len(c.Spot.Deployment.Artifact.Types) > 0 && !slices.Contains(c.Spot.Deployment.Artifact.Types, typ) {
			return false
		}
	}
	return true
}

func (p *pool) checkRelease(ctx context.Context, c PoolConfig, d PoolDependencies) error {
	reduced := slices.ContainsFunc(p.config.Routing.Routes, func(r protocol.Route) bool { return !slices.Contains(c.Routing.Routes, r) })
	if p.config.Spot != nil && c.Spot != nil && !covers(c, p.config.Spot.Deployment.Artifact.Types) {
		reduced = true
	}
	if !reduced {
		return nil
	}
	check := d.ReleaseCheck
	if check == nil || check.Queue != p.config.Routing.Queue || check.Allowed == nil || check.CheckedAt.IsZero() || check.CheckedAt.After(time.Now()) || !covers(c, check.Allowed) {
		return errOwnership
	}
	if c.Spot != nil && check.DeploymentID != c.Spot.Deployment.Artifact.Build.DeploymentID {
		return errOwnership
	}
	remaining := check.Unfinished
	if reader := p.deps.Queue.Compatibility; reader != nil {
		types, err := reader.UnfinishedTypes(ctx, check.Queue)
		if err != nil {
			return errOwnership
		}
		remaining = types
	} else if remaining == nil {
		return errOwnership
	}
	if !covers(c, remaining) || !time.Now().Before(check.ValidUntil) {
		return errOwnership
	}
	for _, m := range p.members {
		if m.ID.Worker.Source == protocol.Spot && !validWorkload(m.capacity, c.Routing.Routes) {
			return errPool
		}
	}
	return nil
}

func (w QueueSwitch) valid(now time.Time) bool {
	if w.OperationID == "" || w.From.Scope == "" || w.From.Scope == w.To.Scope || w.From.Pool != w.To.Pool || !w.SubmissionsClosed || !w.ClaimsStopped || w.CheckedAt.IsZero() || w.CheckedAt.After(now) || !now.Before(w.ValidUntil) || (w.Drained == nil) == (w.Handoff == nil) {
		return false
	}
	if w.Drained != nil {
		return *w.Drained == (QueueBacklog{Complete: true})
	}
	h := w.Handoff
	b := h.Transferred
	return h.ReceiptID != "" && !h.AcceptedAt.Before(w.CheckedAt) && !h.AcceptedAt.After(now) && b.Complete && b.Ready >= 0 && b.Deferred >= 0 && b.Active >= 0 && b.Unresolved >= 0 && b.PendingRecoveries >= 0
}

func (p *pool) verifySwitch(ctx context.Context, w QueueSwitch) error {
	if !w.valid(time.Now()) || p.config.Routing.Queue != w.From || p.snapshot.QueueScope != w.From.Scope || p.snapshot.Revision != w.ExpectedRevision || len(p.members) != 0 || len(p.allocation.Grants) != 0 {
		return errOwnership
	}
	for _, n := range p.snapshot.Nodes {
		if n.Phase != state.Ended {
			return errOwnership
		}
	}
	for _, n := range p.snapshot.Notifications {
		if n.DeliveredAt.IsZero() {
			return errOwnership
		}
	}
	old := p.deps.Queue
	if old.Demand == nil && old.Compatibility == nil {
		return errOwnership
	}
	if old.Occupancy != nil {
		idle := func(id protocol.Session) bool {
			if id.Scope != w.From.Scope {
				return true
			}
			active, err := old.Occupancy.Active(ctx, id)
			return err == nil && len(active) == 0
		}
		for _, s := range p.snapshot.Sessions {
			if !idle(s.ID) {
				return errOwnership
			}
		}
		// 新代上线不代表旧代的执行权已失效。切换时也要检查已归档的会话。
		if p.snapshot.LatestResidentOnly {
			archive, ok := p.store.(state.SessionArchive)
			if !ok {
				return errOwnership
			}
			var before int64
			for {
				page, err := archive.ArchivedSessions(ctx, w.From.Pool, before, 256)
				if err != nil || page.Next < 0 || before != 0 && page.Next >= before {
					return errOwnership
				}
				for _, r := range page.Rows {
					if !idle(r.Session.ID) {
						return errOwnership
					}
				}
				if page.Next == 0 {
					break
				}
				before = page.Next
			}
		}
	}
	if old.Demand != nil {
		req := task.SampleRequest{Queue: w.From, SampleID: protocol.NewID()}
		sample, err := old.Demand.Sample(ctx, req)
		if err != nil || sample.Queue != w.From || sample.SampleID != req.SampleID || sample.SampledAt.IsZero() || !time.Now().Before(sample.ValidUntil) {
			return errOwnership
		}
		var ready int64
		for _, g := range sample.Groups {
			if g.InFlight != 0 || g.Ready < 0 {
				return errOwnership
			}
			ready += g.Ready
		}
		if w.Drained != nil && ready != 0 || w.Handoff != nil && ready > w.Handoff.Transferred.Ready {
			return errOwnership
		}
	}
	if old.Compatibility != nil && w.Drained != nil {
		types, err := old.Compatibility.UnfinishedTypes(ctx, w.From)
		if err != nil || len(types) != 0 {
			return errOwnership
		}
	}
	if !time.Now().Before(w.ValidUntil) {
		return errOwnership
	}
	return nil
}

func (e *runtime) SwitchQueue(ctx context.Context, c PoolConfig, d PoolDependencies, w QueueSwitch) (Retirement, error) {
	var result Retirement
	err := e.withPool(ctx, w.To.Pool, func(p *pool) error {
		if err := configure(&c, &d, e.config); err != nil {
			return err
		}
		if d.Queue.Demand == nil && d.Queue.Compatibility == nil || c.Routing.Queue != w.To || w.OperationID == "" || w.From.Pool != w.To.Pool || w.From.Scope == w.To.Scope {
			return errOwnership
		}
		if p.snapshot.QueueOperationID == w.OperationID {
			if p.snapshot.QueueScope != w.To.Scope {
				return errOwnership
			}
		} else {
			if err := p.verifySwitch(ctx, w); err != nil {
				return err
			}
			if d.Queue.Compatibility != nil {
				types, err := d.Queue.Compatibility.UnfinishedTypes(ctx, w.To)
				if err != nil || !covers(c, types) {
					return errOwnership
				}
			}
			if !time.Now().Before(w.ValidUntil) {
				return errOwnership
			}
			if err := p.commit(ctx, state.Change{QueueChange: &state.QueueChange{From: w.From.Scope, To: w.To.Scope, OperationID: w.OperationID}, Scaling: &state.ScalingHistory{}}); err != nil {
				return err
			}
			p.config, p.deps = c, d
			p.allocation = task.Allocation{ID: p.allocation.ID}
			p.nextReview, p.nextMaintenance = time.Time{}, time.Time{}
			p.estimate = nil
		}
		done := make(chan struct{})
		close(done)
		result.Done = done
		return nil
	})
	return result, err
}
