package engine

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/planner"
	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

var errSample = errors.New("sample_unavailable")
var errAdmission = errors.New("admission_unconfirmed")

func (m *member) alive(at time.Time, timeout time.Duration) bool {
	return m.Latest != nil && at.Sub(m.ReceivedAt) < timeout
}

func (p *pool) plan(ctx context.Context) (planner.Decision, state.ScalingHistory, error) {
	req := task.SampleRequest{Queue: p.config.Routing.Queue, SampleID: protocol.NewID()}
	in := planner.Input{Complete: true, At: time.Now()}
	sampled := p.deps.Queue.Demand != nil && (p.config.Spot == nil || p.config.Spot.FixedDemandSlots == nil)
	joined := map[string]bool{}
	for _, m := range p.ordered() {
		if !m.alive(in.At, p.policy.HeartbeatTimeout) {
			continue
		}
		h := m.Latest
		spot := m.ID.Worker.Source == protocol.Spot
		stopped := spot && m.Issued.Intent == protocol.Drain && h.Applied.Version == m.Issued.Version && h.Applied.ClaimsStopped
		if !stopped && (h.Phase != protocol.Ready || m.intent != protocol.Run || p.maintained(m.ID.Worker)) {
			continue
		}
		if spot {
			joined[m.ID.Worker.ID] = true
		}
		idle := h.Occupied.Empty()
		if !sampled && idle && p.deps.Queue.Occupancy != nil {
			active, err := p.deps.Queue.Occupancy.Active(ctx, m.ID)
			idle = err == nil && len(active) == 0
		}
		a := session.Admission{Session: m.ID, Effective: m.capacity, ClaimsStopped: stopped, Drained: stopped && h.Applied.Drained,
			CanResume: stopped && m.draining && m.intent == protocol.Run && h.Interruption == nil}
		canDrain := spot && !stopped && m.intent == protocol.Run && !m.draining
		in.Workers = append(in.Workers, planner.Member{Admission: a, LocalUsage: h.Usage, IdleVerified: idle, IdleSince: m.idleSince, DrainEligible: canDrain, RecycleEligible: m.draining && idle})
		if stopped {
			req.Finishing = append(req.Finishing, m.ID)
		} else {
			req.Members = append(req.Members, m.ID)
			if canDrain {
				req.Candidates = append(req.Candidates, m.ID)
			}
		}
	}
	for _, n := range p.snapshot.Nodes {
		if joined[n.Owner.NodeID] || n.Phase != state.Reserved && n.Phase != state.Creating && n.Phase != state.Deploying {
			continue
		}
		x := planner.Pending{NodeID: n.Owner.NodeID}
		if c, ok := p.pending[x.NodeID]; ok {
			x.Capacity = &c
		}
		in.Pending = append(in.Pending, x)
	}
	fixed := p.config.Spot != nil && p.config.Spot.FixedDemandSlots != nil
	if p.deps.Queue.Demand != nil && !fixed {
		var d task.Demand
		err := p.waitIO(func() error { var err error; d, err = p.deps.Queue.Demand.Sample(ctx, req); return err })
		if err != nil || d.Queue != req.Queue || d.SampleID != req.SampleID {
			return planner.Decision{}, p.snapshot.Scaling, errSample
		}
		// Included 与需求同一快照。这里只作计划，真正销毁前仍核对各代执行权。
		for i := range in.Workers {
			w := &in.Workers[i]
			used := d.Included[w.Admission.Session]
			w.IdleVerified = w.IdleVerified && used != nil && len(used) == 0
			w.RecycleEligible = w.RecycleEligible && w.IdleVerified
		}
		in.Demand = d
	} else {
		in.Demand = task.Demand{SampleID: req.SampleID, Queue: req.Queue, SampledAt: in.At, ValidUntil: in.At.Add(p.policy.PermitDuration), Included: task.UsageBySession{}}
		for _, w := range in.Workers {
			if w.IdleVerified {
				in.Demand.Included[w.Admission.Session] = []protocol.RouteUsage{}
			}
		}
	}
	in.At = time.Now()
	if p.config.Spot == nil {
		return planner.Decision{SampleID: req.SampleID, Quotas: map[protocol.Session]planner.SessionQuota{}}, p.snapshot.Scaling, nil
	}
	d, h, err := planScaling(p.config, p.deps.Providers, in, p.snapshot)
	// 零在线成员时仍可估算冷启动。停领或恢复中的在线容量未经复检，不能据此推断需要购机。
	if p.snapshot.Pause.Claims {
		d.Blockers = append(d.Blockers, "claims_paused")
	}
	for _, m := range p.members {
		if m.intent != protocol.Run || p.maintained(m.ID.Worker) {
			continue
		}
		paused := p.snapshot.Pause.Claims && m.alive(in.At, p.policy.HeartbeatTimeout) && m.Issued.Intent == protocol.Pause
		if paused || in.At.Before(m.resumeUntil) {
			d.Create = nil
			d.Blockers = append(d.Blockers, "awaiting_worker_checks")
			h = p.snapshot.Scaling
			break
		}
	}
	if p.deploymentBlocked() {
		d.Create = nil
		d.Blockers = append(d.Blockers, "deployment_failures")
	}
	return d, h, err
}

func (p *pool) desired(m *member, d planner.Decision) protocol.Command {
	c := protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: m.intent}
	if slices.Contains(d.Recycle, m.ID) {
		c.Intent = protocol.Stop
	}
	if c.Intent == protocol.Run && (m.draining || slices.Contains(d.Drain, m.ID)) && !slices.Contains(d.Resume, m.ID) {
		c.Intent = protocol.Drain
	}
	if c.Intent == protocol.Run && (p.snapshot.Pause.Claims || p.maintained(m.ID.Worker)) {
		// 新竞价进程仍须用无许可 Run 完成首次自检。Pause 回执不能证明就绪。
		if m.instance == nil || m.Latest != nil && m.Latest.Phase != protocol.Checking {
			c.Intent = protocol.Pause
		}
	}
	if c.Intent == protocol.Run && !p.snapshot.Pause.Claims && m.alive(time.Now(), p.policy.HeartbeatTimeout) && m.Latest.Phase == protocol.Ready {
		a := protocol.Allowance{Capacity: m.capacity, Quota: m.capacity.Slots, MaxPrefetch: min(m.Latest.Offer.MaxPrefetch, p.config.Claims.MaxPrefetch)}
		if m.ID.Worker.Source == protocol.Spot {
			q := d.Quotas[m.ID]
			a.Quota = q.Total
			a.RouteQuotas = q.ByRoute
		}
		c.Permit = &protocol.Permit{Mode: m.Mode, ReservationWindow: p.config.Claims.ResidentResponseTimeout, Allowance: a}
	}
	// 正常心跳不换版。只有实际额度变化或即将过期的条目才重新签发。
	old := m.Issued
	if old.Intent == c.Intent {
		if c.Permit == nil && old.Permit == nil {
			return old
		}
		// 短心跳可推迟纯续期换版，至少留出两个复核及心跳周期。
		// 慢心跳沿用原半周期阈值。任何实际容量变化仍立即换版。
		margin := p.policy.PermitDuration / 2
		if period := max(m.heartbeatInterval, p.policy.ReconcileInterval); period < margin/2 {
			margin = max(p.policy.PermitDuration/3, 2*period)
		}
		if old.Permit != nil && c.Permit != nil && time.Until(old.Permit.ExpiresAt) > margin {
			c.Permit.ExpiresAt = old.Permit.ExpiresAt
			c.Permit.GrantVersion = old.Permit.GrantVersion
			if reflect.DeepEqual(c.Permit, old.Permit) {
				return old
			}
		}
	}
	if c.Permit != nil {
		c.Permit.ExpiresAt = time.Now().Add(p.policy.PermitDuration)
		if c.Permit.ExpiresAt.After(p.lease.ExpiresAt) {
			c.Permit.ExpiresAt = p.lease.ExpiresAt
		}
	}
	return c
}

func (p *pool) install(ctx context.Context, a task.Allocation, conditions []task.Reservation) (task.AdmissionReceipt, error) {
	req := task.AdmissionRequest{Allocation: a, IfStalled: conditions}
	req.Review = task.BindReview(req, p.lease.ExpiresAt, p.config.Claims.ResidentResponseTimeout)
	p.proposedRevision = max(p.proposedRevision, a.ID.Revision)
	var receipt task.AdmissionReceipt
	err := p.waitIO(func() error {
		var err error
		receipt, err = p.deps.Queue.Admission.ApplyAdmission(ctx, req)
		return err
	})
	if err != nil || receipt.ID != a.ID || receipt.Queue != a.Queue || receipt.ReviewVersion == "" || receipt.ObservedAt.IsZero() || !time.Now().Before(p.lease.ExpiresAt) {
		return task.AdmissionReceipt{}, errAdmission
	}
	p.allocation = a
	return receipt, nil
}

// 单路由保留本轮未点名的在途占用，避免把新许可和旧执行挤进同一份额度。
// 同时受原池及路由上限约束。采样不能释放任何占用，安装时仍由任务库逐笔复核。
func boundGrants(a *task.Allocation, unassigned int) {
	if len(a.RouteQuotas) != 1 || a.RouteQuotas[0].Slots != a.SpotQuota {
		return
	}
	remaining := a.SpotQuota
	for _, g := range a.Grants {
		if g.Session.Worker.Source != protocol.Spot {
			continue
		}
		p := g.Allowance
		if p.Quota == 0 {
			continue
		}
		if len(p.Capacity.Routes) != 1 || p.Capacity.Routes[0] != a.RouteQuotas[0].Route || len(p.RouteQuotas) != 1 || p.RouteQuotas[0].Route != a.RouteQuotas[0].Route || p.RouteQuotas[0].Slots != p.Quota || p.Quota > remaining || p.Quota < 0 {
			return
		}
		remaining -= p.Quota
	}
	remaining -= min(remaining, max(0, unassigned))
	if remaining > 0 {
		a.SpotQuota -= remaining
		a.RouteQuotas = slices.Clone(a.RouteQuotas)
		a.RouteQuotas[0].Slots = a.SpotQuota
	}
}

func (p *pool) authorize(ctx context.Context, d planner.Decision) error {
	a := task.Allocation{Queue: p.config.Routing.Queue, SpotQuota: d.SpotQuota, RouteQuotas: d.RouteQuotas, ID: p.allocation.ID}
	if p.deps.Queue.UsesRetryPlan {
		a.RetryDelays = retryDelays(p.config.Retry)
		if len(p.config.RetryByCode) > 0 {
			a.RetryByCode = map[string][]time.Duration{}
			for code, r := range p.config.RetryByCode {
				a.RetryByCode[code] = retryDelays(r)
			}
		}
	}
	// 回执丢失时，队列可能已安装上次提议。新一轮不能给同一版本换内容，
	// 也不能把未经确认的许可交给 Worker。按更高修订号重新核实整池。
	prior := max(p.proposedRevision, p.allocation.ID.Revision)
	unknown := prior - p.allocation.ID.Revision
	next := protocol.AllocationID{Epoch: p.lease.Epoch, Revision: prior + 1}
	commands := make(map[protocol.Session]protocol.Command)
	for _, m := range p.ordered() {
		c := p.desired(m, d)
		if c.Permit != nil && p.deps.Queue.Admission != nil {
			if unknown > 0 {
				c = c.Clone()
				c.Version = m.Issued.Version + unknown + 1
			}
			if c.Version != m.Issued.Version {
				c.Permit.GrantVersion = next
			}
			a.Grants = append(a.Grants, task.Grant{Session: m.ID, CommandVersion: c.Version, Version: c.Permit.GrantVersion, Allowance: c.Permit.Allowance})
		}
		if m.ID.Worker.Source == protocol.Spot && m.Latest != nil && m.Issued.Intent == protocol.Drain && m.Latest.Applied.Version == m.Issued.Version && m.Latest.Applied.ClaimsStopped && c.Permit == nil {
			a.Finishing = append(a.Finishing, m.ID)
		}
		commands[m.ID] = c
	}
	if p.deps.Queue.Admission != nil {
		boundGrants(&a, d.UnassignedSlots)
		if unknown > 0 || !reflect.DeepEqual(a, p.allocation) {
			a.ID = next
		}
		// 首次、撤权、未知结果和有常驻等待窗口的复核一律交给数据库确认。
		var receipt task.AdmissionReceipt
		var err error
		if a.ID != p.allocation.ID || p.config.Claims.ResidentResponseTimeout != 0 || p.snapshot.Pause.Claims || a.ID.Epoch != p.lease.Epoch {
			receipt, err = p.install(ctx, a, nil)
		}
		if err != nil {
			return err
		}
		if len(receipt.Stalled) > 0 {
			a.ID.Revision++
			a.Grants = slices.DeleteFunc(slices.Clone(a.Grants), func(g task.Grant) bool {
				return slices.ContainsFunc(receipt.Stalled, func(r task.Reservation) bool { return r.Session == g.Session })
			})
			if _, err = p.install(ctx, a, receipt.Stalled); err != nil {
				return err
			}
			for _, r := range receipt.Stalled {
				m := p.members[r.Session.Worker]
				if m == nil || m.ID != r.Session {
					continue
				}
				p.pauseResident(m, time.Now(), "resident_stalled")
				commands[m.ID] = p.desired(m, d)
			}
		}
	}
	for _, m := range p.members {
		m.Issued = commands[m.ID]
		if m.Issued.Intent == protocol.Stop {
			m.intent = protocol.Stop
			m.draining = false
		}
		if m.Issued.Permit != nil && p.deps.Queue.Admission != nil {
			v := m.Issued.Permit.GrantVersion
			m.InstalledGrant = &v
		} else {
			m.InstalledGrant = nil
		}
		if slices.Contains(d.Drain, m.ID) {
			m.draining = true
		}
		if slices.Contains(d.Resume, m.ID) {
			m.draining = false
		}
	}
	return nil
}

func estimate(d planner.Decision) *Estimate {
	if d.Quotas == nil {
		return nil
	}
	return &Estimate{DemandSlots: d.DemandSlots, FinishingSlots: d.FinishingSlots, TargetSlots: d.TargetSlots, SpotQuota: d.SpotQuota, MissingSlots: d.MissingSlots,
		RouteQuotas: slices.Clone(d.RouteQuotas), MissingByRoute: slices.Clone(d.MissingByRoute)}
}

func (p *pool) schedule(ctx context.Context, freezeCloud bool) error {
	if p.fenced || !time.Now().Before(p.lease.ExpiresAt) {
		return errOwnership
	}
	// 纯常驻池不采购。无需为了计算恒为零的采购量读取业务表。
	if p.config.Spot == nil {
		p.blockers = nil
		return p.authorize(ctx, planner.Decision{Quotas: map[protocol.Session]planner.SessionQuota{}})
	}
	d, h, err := p.plan(ctx)
	if err != nil {
		return errSample
	}
	if p.snapshot.Pause.Scaling || p.snapshot.Pause.Claims || freezeCloud {
		d.Create, d.Drain, d.Resume, d.Recycle = nil, nil, nil, nil
		h = p.snapshot.Scaling
	}
	p.blockers = slices.Clone(d.Blockers)
	p.estimate = estimate(d)
	if len(d.Create)+len(d.Drain)+len(d.Recycle)+len(d.Blockers) > 0 {
		ev := Event{Code: "scaling", Create: len(d.Create), Drain: len(d.Drain), Recycle: len(d.Recycle), MissingSlots: d.MissingSlots}
		if len(d.Blockers) > 0 {
			ev.ReasonCode = d.Blockers[0]
		}
		p.emit(ev)
	}
	if d.Quotas == nil {
		return nil
	}
	if err = p.authorize(ctx, d); err != nil {
		return err
	}
	if len(d.Drain) > 0 {
		h.LastScaleInAt = time.Now()
	}
	if len(d.Create)+len(d.Recycle) > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.backgroundBudget())
		defer cancel()
	}
	for _, c := range d.Create {
		if err = p.create(ctx, c); err != nil {
			return err
		}
		h.LastScaleOutAt = time.Now()
	}
	for _, s := range d.Recycle {
		for _, n := range p.snapshot.Nodes {
			if n.Owner.NodeID == s.Worker.ID && n.Instance != nil {
				if err := p.terminate(ctx, n); err != nil {
					return err
				}
			}
		}
	}
	if h != p.snapshot.Scaling {
		return p.commit(ctx, state.Change{Scaling: &h})
	}
	return nil
}

func retryDelays(r RetryPolicy) []time.Duration {
	if len(r.Delays) > 0 {
		out := slices.Clone(r.Delays)
		for len(out) < r.MaxAttempts-1 {
			out = append(out, out[len(out)-1])
		}
		return out
	}
	delays := make([]time.Duration, 0, max(0, r.MaxAttempts-1))
	delay := r.InitialBackoff
	for i := 1; i < r.MaxAttempts; i++ {
		delays = append(delays, delay)
		delay += min(delay, r.MaxBackoff-delay)
	}
	return delays
}
