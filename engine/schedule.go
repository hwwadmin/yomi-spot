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
	joined := map[string]bool{}
	for _, m := range p.ordered() {
		if !m.alive(in.At, p.policy.HeartbeatTimeout) {
			continue
		}
		h := m.Latest
		spot := m.ID.Worker.Source == protocol.Spot
		stopped := spot && m.Issued.Intent == protocol.Drain && h.Applied.Version == m.Issued.Version && h.Applied.ClaimsStopped
		if !stopped && (h.Phase != protocol.Ready || m.intent != protocol.Run) {
			continue
		}
		if spot {
			joined[m.ID.Worker.ID] = true
		}
		idle := h.Occupied.Empty()
		if idle && p.deps.Queue.Occupancy != nil {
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
		d, err := p.deps.Queue.Demand.Sample(ctx, req)
		if err != nil || d.Queue != req.Queue || d.SampleID != req.SampleID {
			return planner.Decision{}, p.snapshot.Scaling, errSample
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
	if p.deploymentBlocked() {
		d.Create = nil
		d.Blockers = append(d.Blockers, "deployment_failures")
	}
	if p.paused {
		d.Create = nil
		d.Drain = nil
		d.Resume = nil
		d.Recycle = nil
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
	if c.Intent == protocol.Run && m.alive(time.Now(), p.policy.HeartbeatTimeout) && m.Latest.Phase == protocol.Ready {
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
		if old.Permit != nil && c.Permit != nil && time.Until(old.Permit.ExpiresAt) > p.policy.PermitDuration/2 {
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
	receipt, err := p.deps.Queue.Admission.ApplyAdmission(ctx, req)
	if err != nil || receipt.ID != a.ID || receipt.Queue != a.Queue || receipt.ReviewVersion == "" || receipt.ObservedAt.IsZero() || !time.Now().Before(p.lease.ExpiresAt) {
		return task.AdmissionReceipt{}, errAdmission
	}
	p.allocation = a
	return receipt, nil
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
		if unknown > 0 || !reflect.DeepEqual(a, p.allocation) {
			a.ID = next
		}
		receipt, err := p.install(ctx, a, nil)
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
				m.intent = protocol.Pause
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

func (p *pool) schedule(ctx context.Context) error {
	d, h, err := p.plan(ctx)
	if err != nil {
		return errSample
	}
	p.blockers = slices.Clone(d.Blockers)
	p.estimate = estimate(d)
	if d.Quotas == nil {
		return nil
	}
	if err = p.authorize(ctx, d); err != nil {
		return err
	}
	if len(d.Drain) > 0 {
		h.LastScaleInAt = time.Now()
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
	delays := make([]time.Duration, 0, max(0, r.MaxAttempts-1))
	delay := r.InitialBackoff
	for i := 1; i < r.MaxAttempts; i++ {
		delays = append(delays, delay)
		delay += min(delay, r.MaxBackoff-delay)
	}
	return delays
}
