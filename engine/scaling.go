package engine

import (
	"slices"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/planner"
	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

type scalingError string

func (e scalingError) Field() string { return string(e) }
func (e scalingError) Code() string  { return "invalid_scaling_config" }
func (e scalingError) Error() string { return e.Code() + ": " + e.Field() }

// Validate 检查可离线判定的伸缩约束。零步长和零小时上限表示只受总台数限制。
func (p ScalingPolicy) Validate() error {
	if p.MaxSpotNodes <= 0 || p.MinSpotNodes < 0 || p.MinSpotNodes > p.MaxSpotNodes {
		return scalingError("Scaling.MaxSpotNodes")
	}
	if p.MinSlots < 0 || p.BacklogPerSlot < 0 || p.MaxQueueWait < 0 {
		return scalingError("Scaling")
	}
	w, l := p.Windows, p.Limits
	if w.ScaleOutWindow < 0 || w.ScaleInWindow < 0 || w.ScaleOutCooldown < 0 || w.ScaleInCooldown < 0 || w.RequiredSamples < 0 ||
		w.MinUptime < 0 || w.IdleTimeout < 0 || w.DrainTimeout < 0 {
		return scalingError("Scaling.Windows")
	}
	if l.MaxCreatePerStep < 0 || l.MaxDrainPerStep < 0 || l.MaxPurchasesPerHour < 0 || l.MaxLifetime < 0 || l.ReplacementLead < 0 ||
		l.ReplacementLead > 0 && l.ReplacementLead >= l.MaxLifetime {
		return scalingError("Scaling.Limits")
	}
	return nil
}

// 这里只核对出价形式。币种和价格精度等平台约束留给提供商校验。
func validBid(b provider.Bid) bool {
	if b.Mode == provider.PlatformDefault {
		return b.MaxPrice == "" && b.Currency == ""
	}
	if b.Mode != provider.PriceCeiling || b.Currency == "" {
		return false
	}
	whole, fraction, dot := strings.Cut(b.MaxPrice, ".")
	if whole == "" || dot && fraction == "" {
		return false
	}
	positive := false
	for _, c := range whole + fraction {
		if c < '0' || c > '9' {
			return false
		}
		positive = positive || c != '0'
	}
	return positive
}

func scalingCandidates(pool PoolConfig, bindings []ProviderBinding, at time.Time) ([]planner.Candidate, error) {
	routes := pool.Routing.Routes
	if len(routes) == 0 {
		return nil, scalingError("Routing.Routes")
	}
	if _, err := matching.Free(matching.Member{Capacity: protocol.Capacity{Routes: routes}}); err != nil {
		return nil, scalingError("Routing.Routes")
	}
	artifact := pool.Spot.Deployment.Artifact
	homogeneous := true
	for _, r := range pool.Residents {
		c := r.Capacity
		if len(c.Routes) == 0 {
			c.Routes = routes
		}
		if c.Slots <= 0 || !validWorkload(c, routes) {
			return nil, scalingError("Residents.Capacity")
		}
		if !matching.Interchangeable(routes, c) {
			homogeneous = false
		}
	}
	var candidates []planner.Candidate
	inherited := false
	for i, b := range bindings {
		scope := b.Profile.Scope
		if scope.Account == "" || scope.Region == "" || scope.Provider == "" {
			return nil, scalingError("Providers.Profile.Scope")
		}
		for _, prev := range bindings[:i] {
			if prev.Profile.Scope == scope {
				return nil, scalingError("Providers.Profile.Scope")
			}
		}
		seen := make(map[string]bool)
		for _, spec := range b.Profile.Candidates {
			if spec.Key == "" || seen[spec.Key] || spec.Slots <= 0 || spec.MachineType == "" || spec.Zone == "" || !validBid(spec.Bid) ||
				artifact.Build.OS != "" && artifact.Build.OS != spec.OS || artifact.Build.Arch != "" && artifact.Build.Arch != spec.Arch {
				return nil, scalingError("Providers.Profile.Candidates")
			}
			seen[spec.Key] = true
			work, ok := b.Workloads[spec.Key]
			if !ok {
				if len(b.Workloads) > 0 {
					return nil, scalingError("Providers.Workloads")
				}
				inherited = true
				work.Routes = routes
			}
			c := protocol.Capacity{Slots: spec.Slots, Routes: work.Routes, TypeLimits: work.TypeLimits}
			if !validWorkload(c, routes) {
				return nil, scalingError("Providers.Workloads")
			}
			if !matching.Interchangeable(routes, c) {
				homogeneous = false
			}
			for _, r := range c.Routes {
				if len(artifact.Types) > 0 && !slices.Contains(artifact.Types, r.Type) {
					return nil, scalingError("Deployment.Artifact.Types")
				}
			}
			if !b.ValidUntil.IsZero() && !at.Before(b.ValidUntil) {
				continue
			}
			candidates = append(candidates, planner.Candidate{Scope: scope, Spec: spec, Routes: c.Routes, TypeLimits: c.TypeLimits})
		}
		for key := range b.Workloads {
			if !seen[key] {
				return nil, scalingError("Providers.Workloads")
			}
		}
	}
	if !homogeneous && (inherited || pool.Spot.FixedDemandSlots != nil) {
		return nil, scalingError("Providers.Workloads")
	}
	return candidates, nil
}

func validWorkload(c protocol.Capacity, routes []protocol.Route) bool {
	if _, err := matching.Free(matching.Member{Capacity: c}); err != nil {
		return false
	}
	for _, r := range c.Routes {
		if !slices.Contains(routes, r) {
			return false
		}
	}
	return true
}

// planScaling 只返回试算与更新后的采样历史。实际动作时间由调用端在动作生效时记录。
func planScaling(pool PoolConfig, bindings []ProviderBinding, in planner.Input, st state.Snapshot) (planner.Decision, state.ScalingHistory, error) {
	h := st.Scaling
	if pool.Spot == nil {
		return planner.Decision{}, h, scalingError("Spot")
	}
	p := pool.Spot.Scaling
	if err := p.Validate(); err != nil {
		return planner.Decision{}, h, err
	}
	candidates, err := scalingCandidates(pool, bindings, in.At)
	if err != nil {
		return planner.Decision{}, h, err
	}
	if fixed := pool.Spot.FixedDemandSlots; fixed != nil {
		if *fixed < 0 || len(in.Demand.Groups) != 0 || in.Demand.TargetSlots != nil && *fixed != *in.Demand.TargetSlots {
			return planner.Decision{}, h, scalingError("Spot.FixedDemandSlots")
		}
		in.Demand.TargetSlots = fixed
	}
	if in.Demand.Queue != pool.Routing.Queue || st.Pool != in.Demand.Queue.Pool || st.QueueScope != in.Demand.Queue.Scope ||
		in.Demand.SampledAt.Before(h.LastSampleAt) {
		in.Complete = false
	}
	urgent := false
	for _, g := range in.Demand.Groups {
		if !slices.Contains(pool.Routing.Routes, g.Route) {
			in.Complete = false
		}
		if p.MaxQueueWait > 0 && g.Ready > 0 && !g.OldestReadyAt.IsZero() && in.At.Sub(g.OldestReadyAt) >= p.MaxQueueWait {
			urgent = true
		}
	}
	w := p.Windows
	if w.RequiredSamples == 0 {
		w.RequiredSamples = 2
	}
	if w.ScaleInWindow == 0 {
		w.ScaleInWindow = 30 * time.Second
	}
	if w.MinUptime == 0 {
		w.MinUptime = 3 * time.Minute
	}
	if w.IdleTimeout == 0 {
		w.IdleTimeout = time.Minute
	}
	in.Match = matching.Match
	// 从操作记录恢复退避窗口，接管副本也不能在每个采样周期重复下单。
	for _, op := range st.Operations {
		if op.Kind != state.Create || op.Status != provider.Rejected || !in.At.Before(op.RetryAt) {
			continue
		}
		for _, n := range st.Nodes {
			if n.Owner.CreateOperationID != op.ID || n.Owner.NodeID != op.NodeID {
				continue
			}
			candidates = slices.DeleteFunc(candidates, func(c planner.Candidate) bool {
				return c.Scope == n.Scope && (op.Failure != provider.NoCapacity || c.Spec.Key == n.CandidateKey)
			})
			break
		}
	}
	in.Candidates = candidates
	in.MinSlots, in.MinSpotNodes, in.BacklogPerSlot = p.MinSlots, p.MinSpotNodes, max(1, p.BacklogPerSlot)
	if urgent {
		in.BacklogPerSlot = 1
	}
	in.Workers = slices.Clone(in.Workers)
	nodes := make(map[string]time.Time)
	for _, n := range st.Nodes {
		if n.Phase != state.Ended {
			nodes[n.Owner.NodeID] = n.CreatedAt
		}
	}
	for _, x := range in.Pending {
		if _, ok := nodes[x.NodeID]; !ok {
			nodes[x.NodeID] = time.Time{}
		}
	}
	cold := true
	for i, m := range in.Workers {
		a := m.Admission
		if !a.ClaimsStopped && a.Effective.Slots > 0 {
			cold = false
		}
		if a.Session.Worker.Source != protocol.Spot {
			continue
		}
		id := a.Session.Worker.ID
		created := nodes[id]
		nodes[id] = created
		in.Workers[i].RecycleEligible = m.RecycleEligible && !created.IsZero() && in.At.Sub(created) >= w.MinUptime &&
			!m.IdleSince.IsZero() && in.At.Sub(m.IdleSince) >= w.IdleTimeout
	}
	in.CreateBudget = max(0, p.MaxSpotNodes-len(nodes))
	in.DrainBudget = len(in.Workers)
	if l := p.Limits; l.MaxCreatePerStep > 0 {
		in.CreateBudget = min(in.CreateBudget, l.MaxCreatePerStep)
	}
	if l := p.Limits; l.MaxDrainPerStep > 0 {
		in.DrainBudget = min(in.DrainBudget, l.MaxDrainPerStep)
	}
	if p.Limits.MaxPurchasesPerHour > 0 {
		in.CreateBudget = min(in.CreateBudget, max(0, p.Limits.MaxPurchasesPerHour-purchasesLastHour(st.Purchases, in.At)))
	}
	d := planner.Default{}.Plan(in)
	at := in.Demand.SampledAt
	if d.Quotas == nil {
		h.DeficitSince, h.SurplusSince = time.Time{}, time.Time{}
		h.DeficitSamples, h.SurplusSamples = 0, 0
		return d, h, nil
	}
	if at.After(h.LastSampleAt) {
		h.LastSampleAt = at
		h.DeficitSince, h.DeficitSamples = observeWindow(at, h.DeficitSince, h.DeficitSamples, len(d.Create) > 0 || slices.Contains(d.Blockers, "create_budget"))
		h.SurplusSince, h.SurplusSamples = observeWindow(at, h.SurplusSince, h.SurplusSamples, len(d.Drain) > 0)
	}
	// 冷启动与超时工作可跳过积压确认，不能绕过采购上限和冷却。
	if len(d.Create) > 0 && (!urgent && !(cold && d.DemandSlots > d.FinishingSlots) &&
		(h.DeficitSamples < w.RequiredSamples || at.Sub(h.DeficitSince) < w.ScaleOutWindow) || in.At.Sub(h.LastScaleOutAt) < w.ScaleOutCooldown) {
		d.Create = nil
		d.Blockers = append(d.Blockers, "scale_out_window")
	}
	if len(d.Drain) > 0 && (h.SurplusSamples < w.RequiredSamples || at.Sub(h.SurplusSince) < w.ScaleInWindow || in.At.Sub(h.LastScaleInAt) < w.ScaleInCooldown) {
		// 窗口内按真实接单集合分配额度，未生效的试排不能提前停掉保留节点。
		in.DrainBudget = 0
		d = planner.Default{}.Plan(in)
		d.Blockers = append(d.Blockers, "scale_in_window")
	}
	return d, h, nil
}

// 与 Inspect 使用同一滚动窗口。采购请求发出前即占用额度，未确认回执也计入。
func purchasesLastHour(rows []state.Purchase, now time.Time) int {
	paid := make(map[string]bool)
	for _, buy := range rows {
		if now.Sub(buy.At) < time.Hour {
			paid[buy.OperationID] = true
		}
	}
	return len(paid)
}

func observeWindow(at, since time.Time, n int, active bool) (time.Time, int) {
	if !active {
		return time.Time{}, 0
	}
	if n == 0 {
		return at, 1
	}
	return since, n + 1
}
