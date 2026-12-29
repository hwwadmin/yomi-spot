package engine

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/planner"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

func (p *pool) create(ctx context.Context, c planner.Placement) error {
	cloud := p.provider(c.Scope)
	if cloud == nil {
		return errOwnership
	}
	choices, err := scalingCandidates(p.config, p.deps.Providers, time.Now())
	if err != nil {
		return err
	}
	for _, choice := range choices {
		if choice.Scope != c.Scope || choice.Spec.Key != c.CandidateKey {
			continue
		}
		now := time.Now()
		owner := provider.Owner{Pool: p.lease.Pool, NodeID: protocol.NewID(), CreateOperationID: protocol.NewID()}
		op := state.Operation{ID: owner.CreateOperationID, Kind: state.Create, NodeID: owner.NodeID, IdempotencyKey: protocol.NewID(), RegisteredAt: now, LaunchedDeploymentID: p.config.Spot.Deployment.Artifact.Build.DeploymentID}
		capacity := protocol.Capacity{Slots: choice.Spec.Slots, Routes: choice.Routes, TypeLimits: choice.TypeLimits}
		n := state.Node{CapacityID: capacityID(capacity), Owner: owner, Scope: c.Scope, ReservedSlots: choice.Spec.Slots, CandidateKey: choice.Spec.Key, Phase: state.Creating, ReservedAt: now}
		if err = p.commit(ctx, state.Change{Nodes: []state.Node{n}, Operations: []state.Operation{op}, Purchases: []state.Purchase{{OperationID: op.ID, At: now}}}); err != nil {
			return err
		}
		p.pending[owner.NodeID] = capacity
		res, _ := cloud.Create(ctx, provider.CreateRequest{Owner: owner, Scope: c.Scope, Candidate: choice.Spec, IdempotencyKey: op.IdempotencyKey, DeploymentID: op.LaunchedDeploymentID})
		op.Status, op.RequestID, op.Failure, op.Attempts, op.UpdatedAt = res.Status, res.RequestID, res.Failure, 1, time.Now()
		if res.Status == provider.Rejected {
			// 已经明确拒绝的操作不能逐轮重放。缺货可改选其他规格，其余错误先暂停这一范围。
			op.CompletedAt = op.UpdatedAt
			op.RetryAt = op.UpdatedAt.Add(max(time.Minute, p.config.Spot.Scaling.Windows.ScaleOutCooldown))
			n.Phase, n.EndedAt = state.Ended, op.CompletedAt
			delete(p.pending, owner.NodeID)
		} else if (res.Status == provider.Accepted || res.Status == provider.Confirmed) && res.Instance != nil && res.Instance.Provider == c.Scope.Provider && res.Instance.Region == c.Scope.Region && res.Instance.Account == c.Scope.Account && res.Instance.ID != "" {
			instance := *res.Instance
			n.Phase, n.Instance, n.CreatedAt = state.Deploying, &instance, time.Now()
		} else {
			op.Status = provider.Uncertain
		}
		if err = p.commit(ctx, state.Change{Nodes: []state.Node{n}, Operations: []state.Operation{op}}); err != nil {
			return err
		}
		if n.Instance == nil {
			return errors.New("creation_unconfirmed")
		}
		return nil
	}
	return errOwnership
}

func (p *pool) terminate(ctx context.Context, n state.Node) error {
	if n.Phase == state.Terminating || n.Phase == state.Ended || !p.verified(ctx, n, n.Phase == state.Deploying || n.AnomalyCode == "worker_offline") {
		return errOwnership
	}
	op := state.Operation{ID: protocol.NewID(), Kind: state.Terminate, NodeID: n.Owner.NodeID, Target: n.Instance, IdempotencyKey: protocol.NewID(), RegisteredAt: time.Now()}
	n.Phase = state.Terminating
	if err := p.commit(ctx, state.Change{Nodes: []state.Node{n}, Operations: []state.Operation{op}}); err != nil {
		return err
	}
	cloud := p.provider(n.Scope)
	if cloud == nil {
		return errOwnership
	}
	res, _ := cloud.Terminate(ctx, provider.TerminateRequest{Owner: n.Owner, Instance: *n.Instance, OperationID: op.ID})
	op.Status, op.RequestID, op.Failure, op.Attempts, op.UpdatedAt = res.Status, res.RequestID, res.Failure, 1, time.Now()
	if res.Status == provider.Confirmed {
		n.Phase, n.EndedAt, n.Observed = state.Ended, time.Now(), provider.Released
	}
	return p.recordObservation(ctx, state.Change{Nodes: []state.Node{n}, Operations: []state.Operation{op}})
}

func (e *runtime) Recycle(ctx context.Context, r RecycleRequest) error {
	return e.withPool(ctx, r.Owner.Pool, func(p *pool) error {
		for _, n := range p.snapshot.Nodes {
			if n.Owner != r.Owner || n.Instance == nil || *n.Instance != r.Instance {
				continue
			}
			id := protocol.WorkerID{Pool: r.Owner.Pool, ID: r.Owner.NodeID, Source: protocol.Spot}
			m := p.members[id]
			if m == nil || !m.alive(time.Now(), p.policy.HeartbeatTimeout) || m.Issued.Intent != protocol.Drain || m.Latest.Applied.Version != m.Issued.Version || !m.Latest.Applied.Drained {
				return errOwnership
			}
			if reader := p.deps.Queue.Occupancy; reader != nil {
				active, err := reader.Active(ctx, m.ID)
				if err != nil || len(active) > 0 {
					return errOwnership
				}
			}
			if err := p.terminate(ctx, n); err != nil {
				return err
			}
			m.intent = protocol.Stop
			m.Issued = p.desired(m, planner.Decision{})
			return nil
		}
		return errOwnership
	})
}

func (e *runtime) SetIntent(ctx context.Context, t Target, intent protocol.Intent) error {
	if t.WorkerID != "" && t.Source == "" || !slices.Contains([]protocol.Intent{protocol.Run, protocol.Pause, protocol.Drain, protocol.Stop}, intent) {
		return errPool
	}
	return e.withPool(ctx, t.Pool, func(p *pool) error {
		var changes []state.Session
		for _, rec := range p.snapshot.Sessions {
			id := rec.ID.Worker
			m := p.members[id]
			if m != nil && rec.ID == m.ID && (t.Source == "" || id.Source == t.Source) && (t.WorkerID == "" || id.ID == t.WorkerID) {
				rec.RequestedIntent = intent
				changes = append(changes, rec)
			}
		}
		if len(changes) == 0 {
			return errPool
		}
		if err := p.commit(ctx, state.Change{Sessions: changes}); err != nil {
			return err
		}
		for _, rec := range changes {
			m := p.members[rec.ID.Worker]
			m.intent, m.draining = intent, false
			// 主动停领不依赖下一轮采样成功。恢复接单仍须完成授权复核。
			if intent != protocol.Run {
				m.Issued = p.desired(m, planner.Decision{})
				m.InstalledGrant = nil
			}
		}
		p.nextReview = time.Time{}
		return nil
	})
}

func (e *runtime) SetScalingPaused(ctx context.Context, id protocol.Pool, paused bool) error {
	return e.withPool(ctx, id, func(p *pool) error { p.paused = paused; p.nextReview = time.Time{}; return nil })
}

func (p *pool) view() PoolView {
	at := time.Now()
	v := PoolView{Pool: p.lease.Pool, QueueScope: p.snapshot.QueueScope, QueueOperationID: p.snapshot.QueueOperationID, Revision: p.snapshot.Revision,
		ObservedAt: at, ScalingPaused: p.paused, Blockers: slices.Clone(p.blockers)}
	cap := &v.Capacity
	cap.ResidentRegistered = len(p.config.Residents)
	if p.estimate != nil {
		copy := *p.estimate
		copy.MissingByRoute = slices.Clone(copy.MissingByRoute)
		copy.RouteQuotas = slices.Clone(copy.RouteQuotas)
		cap.Estimate = &copy
	}
	for _, r := range p.config.Residents {
		id := protocol.WorkerID{Pool: v.Pool, Source: protocol.Resident, ID: r.ID}
		if p.members[id] == nil {
			v.Workers = append(v.Workers, WorkerView{Worker: id, Phase: protocol.Offline})
		}
	}
	for _, m := range p.ordered() {
		sid := m.ID
		w := WorkerView{Worker: sid.Worker, Session: &sid, Build: m.build, ClaimMode: m.Mode, Intent: m.Issued.Intent, Phase: protocol.Registering}
		if h := m.Latest; h != nil {
			w.Phase, w.Applied, w.Occupied, w.LastHeartbeatAt = h.Phase, h.Applied, h.Occupied, m.ReceivedAt
			if !m.alive(at, p.policy.HeartbeatTimeout) {
				w.Phase = protocol.Offline
			}
		}
		if permit := m.Issued.Permit; permit != nil && at.Before(permit.ExpiresAt) && w.Phase == protocol.Ready {
			w.AdmissionReady = p.deps.Queue.Admission == nil || m.InstalledGrant != nil
			w.Quota = permit.Quota
			w.ReadySlots = m.capacity.Slots
			o := w.Occupied
			used := o.Claiming + o.Prefetched + o.Executing + o.Releasing + o.Committing + o.Unresolved
			w.FreeSlots = max(0, w.ReadySlots-used)
			if sid.Worker.Source == protocol.Resident {
				cap.ResidentReady++
				cap.ResidentSlots += w.ReadySlots
				cap.ResidentFree += w.FreeSlots
			} else {
				cap.SpotReady++
				cap.SpotSlots += w.ReadySlots
				cap.SpotOccupied += used
			}
		}
		v.Workers = append(v.Workers, w)
	}
	for _, n := range p.snapshot.Nodes {
		nv := NodeView{Owner: n.Owner, Phase: n.Phase, Observed: n.Observed, ObservedAt: n.ObservedAt, ReservedSlots: n.ReservedSlots, AnomalyCode: n.AnomalyCode}
		if n.Instance != nil {
			x := *n.Instance
			nv.Instance = &x
		}
		if n.Deployment != nil {
			r := *n.Deployment
			nv.Deployment = &r
		}
		if n.Phase != state.Ended {
			cap.AllocatedSpotNodes++
		}
		if n.Phase == state.Creating || n.Phase == state.Reserved || n.Phase == state.Deploying {
			cap.PendingSlots += n.ReservedSlots
		}
		v.Nodes = append(v.Nodes, nv)
	}
	return v
}

func (e *runtime) Inspect(ctx context.Context, id protocol.Pool) (v PoolView, err error) {
	err = e.withPool(ctx, id, func(p *pool) error { v = p.view(); return nil })
	return
}

func (e *runtime) Preview(ctx context.Context, id protocol.Pool) (plan Plan, err error) {
	err = e.withPool(ctx, id, func(p *pool) error {
		d, _, err := p.plan(ctx)
		if err != nil {
			return err
		}
		plan = Plan{SampleID: d.SampleID, Pool: id, Revision: p.snapshot.Revision, AsOf: time.Now(), Capacity: p.view().Capacity, Blockers: d.Blockers}
		plan.Capacity.Estimate = estimate(d)
		for _, x := range d.Create {
			idx := slices.IndexFunc(plan.Purchases, func(r Purchase) bool { return x.Scope == r.Scope && x.CandidateKey == r.CandidateKey })
			if idx >= 0 {
				plan.Purchases[idx].Count++
			} else {
				plan.Purchases = append(plan.Purchases, Purchase{Scope: x.Scope, CandidateKey: x.CandidateKey, Count: 1})
			}
		}
		for _, m := range p.ordered() {
			c := p.desired(m, d)
			a := Action{Session: m.ID, Intent: c.Intent}
			if c.Permit != nil {
				a.Quota = c.Permit.Quota
				a.RouteQuotas = slices.Clone(c.Permit.RouteQuotas)
			}
			plan.Actions = append(plan.Actions, a)
		}
		return nil
	})
	return
}
