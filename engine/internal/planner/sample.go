package planner

import (
	"math"
	"slices"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

type usage = protocol.RouteUsage

// sample 在所有试排中保持不变。open 不含已经绑定到点名会话的执行。
type sample struct {
	total      int
	unassigned int // 单路由中尚未计入本轮点名会话的在途数。
	open       []usage
	scalar     bool
}

func readSample(in Input) (sample, string) {
	d := in.Demand
	if !in.Complete || in.At.IsZero() || d.SampleID == "" || d.SampledAt.IsZero() || d.SampledAt.After(in.At) || !in.At.Before(d.ValidUntil) ||
		d.Queue.Scope == "" || d.Queue.Pool.Name == "" || d.Queue.Pool.Namespace == "" {
		return sample{}, "invalid_sample"
	}
	if in.MinSlots < 0 || in.MinSpotNodes < 0 || in.CreateBudget < 0 || in.DrainBudget < 0 || in.BacklogPerSlot < 0 {
		return sample{}, "invalid_policy"
	}
	s := sample{scalar: d.TargetSlots != nil}
	flights := make(map[protocol.Route]int)
	if s.scalar {
		if len(d.Groups) > 0 || *d.TargetSlots < 0 || !interchangeable(in) {
			return sample{}, "invalid_target"
		}
		s.total = *d.TargetSlots
	}
	per := int64(max(1, in.BacklogPerSlot))
	for _, g := range d.Groups {
		if _, ok := flights[g.Route]; ok || !matching.ValidRoute(g.Route) || g.Ready < 0 || g.ReadyWeight < 0 || (g.ReadyWeight > 0 && (g.Ready == 0 || g.ReadyWeight < g.Ready)) || g.InFlight < 0 || g.InFlight > math.MaxInt || g.OldestReadyAt.After(in.At) {
			return sample{}, "invalid_group"
		}
		flights[g.Route] = int(g.InFlight)
		n := int(g.InFlight)
		if g.TargetSlots != nil {
			if *g.TargetSlots < n {
				return sample{}, "invalid_target"
			}
			n = *g.TargetSlots
		} else if g.Ready > 0 {
			extra := min(g.Ready, 1+(max(g.Ready, g.ReadyWeight)-1)/per)
			if extra > int64(math.MaxInt-n) {
				return sample{}, "demand_overflow"
			}
			n += int(extra)
		}
		if n > math.MaxInt-s.total {
			return sample{}, "demand_overflow"
		}
		s.total += n
		s.open = append(s.open, usage{Route: g.Route, Slots: n})
	}
	seen := make(map[protocol.WorkerID]bool)
	known := make(map[protocol.Session]bool)
	scalarLeft := s.total
	slots := 0
	for _, w := range in.Workers {
		a := w.Admission
		id := a.Session
		if id.Scope != d.Queue.Scope || id.Worker.Pool != d.Queue.Pool || id.Worker.ID == "" || id.ID == "" || id.Generation == 0 || id.BootID == "" ||
			(id.Worker.Source != protocol.Resident && id.Worker.Source != protocol.Spot) || seen[id.Worker] || a.Drained && !a.ClaimsStopped {
			return sample{}, "invalid_session"
		}
		seen[id.Worker] = true
		rows := d.Included[id]
		if rows == nil && (a.ClaimsStopped && id.Worker.Source == protocol.Spot || !s.scalar && !w.IdleVerified) {
			return sample{}, "unknown_occupancy"
		}
		known[id] = true
		if a.Effective.Slots < 0 || a.Effective.Slots > math.MaxInt-slots {
			return sample{}, "capacity_overflow"
		}
		slots += a.Effective.Slots
		if _, err := matching.Free(matching.Member{Capacity: a.Effective, Occupied: rows}); err != nil {
			return sample{}, "invalid_capacity"
		}
		if _, err := matching.Free(matching.Member{Capacity: a.Effective, Occupied: w.LocalUsage}); err != nil {
			return sample{}, "invalid_local_usage"
		}
		if w.IdleVerified && (nonempty(rows) || nonempty(w.LocalUsage)) {
			return sample{}, "conflicting_idle"
		}
		for _, u := range rows {
			if s.scalar {
				if u.Slots > scalarLeft {
					return sample{}, "inconsistent_inflight"
				}
				scalarLeft -= u.Slots
				continue
			}
			if flights[u.Route] < u.Slots {
				return sample{}, "inconsistent_inflight"
			}
			flights[u.Route] -= u.Slots
			if a.ClaimsStopped && id.Worker.Source == protocol.Resident {
				// 只有已确认停领的竞价会话计入收尾量。
				continue
			}
			for i, n := range s.open {
				if n.Route == u.Route {
					s.open[i].Slots -= u.Slots
				}
			}
		}
	}
	for id := range d.Included {
		if !known[id] {
			return sample{}, "unexpected_session"
		}
	}
	for _, p := range in.Pending {
		key := protocol.WorkerID{Pool: d.Queue.Pool, Source: protocol.Spot, ID: p.NodeID}
		if p.NodeID == "" || seen[key] {
			return sample{}, "duplicate_node"
		}
		seen[key] = true
		if p.Capacity == nil {
			continue
		}
		if p.Capacity.Slots <= 0 || p.Capacity.Slots > math.MaxInt-slots {
			return sample{}, "capacity_overflow"
		}
		slots += p.Capacity.Slots
		if _, err := matching.Free(matching.Member{Capacity: *p.Capacity}); err != nil {
			return sample{}, "invalid_pending"
		}
	}
	for _, c := range in.Candidates {
		if c.Spec.Key == "" || c.Spec.Slots <= 0 {
			return sample{}, "invalid_candidate"
		}
		if _, err := matching.Free(c.member()); err != nil {
			return sample{}, "invalid_candidate"
		}
	}
	if len(s.open) == 1 {
		// flights 已扣除 Included，不能把正在执行的本代任务再留一份额度。
		s.unassigned = flights[s.open[0].Route]
	}
	return s, ""
}

// 整池目标没有分路由的需求量，只有所有槽位均可互换时才能安全使用。
func interchangeable(in Input) bool {
	var routes []protocol.Route
	check := func(c protocol.Capacity) bool {
		if routes == nil {
			routes = c.Routes
		}
		return matching.Interchangeable(routes, c)
	}
	for _, w := range in.Workers {
		if !check(w.Admission.Effective) {
			return false
		}
	}
	for _, p := range in.Pending {
		if p.Capacity != nil && !check(*p.Capacity) {
			return false
		}
	}
	for _, c := range in.Candidates {
		if !check(c.member().Capacity) {
			return false
		}
	}
	return true
}

func (c Candidate) member() matching.Member {
	return matching.Member{Capacity: protocol.Capacity{Slots: c.Spec.Slots, Routes: c.Routes, TypeLimits: c.TypeLimits}}
}

func nonempty(rows []usage) bool {
	for _, u := range rows {
		if u.Slots != 0 {
			return true
		}
	}
	return false
}

func total(us []usage) int {
	n := 0
	for _, u := range us {
		n += u.Slots
	}
	return n
}

// 同一任务可能同时出现在队列与本地快照，只用较大值限制新分配。
func occupied(w Member, rows []usage) []usage {
	if len(w.LocalUsage) == 0 {
		return rows
	}
	out := slices.Clone(rows)
	for _, u := range w.LocalUsage {
		i := slices.IndexFunc(out, func(x usage) bool { return x.Route == u.Route })
		if i < 0 {
			out = append(out, u)
		} else {
			out[i].Slots = max(out[i].Slots, u.Slots)
		}
	}
	return out
}
