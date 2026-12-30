package planner

import (
	"slices"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// fit 的工作集只包含已就绪节点。在途与拟购机器只能抵扣采购缺口。
type fit struct {
	decision Decision
	spots    int
	slots    int
}

func (s sample) fit(in Input) (fit, error) {
	d := Decision{SampleID: in.Demand.SampleID, DemandSlots: s.total, UnassignedSlots: s.unassigned, Quotas: make(map[protocol.Session]SessionQuota)}
	var residents, spots []matching.Member
	var ids []protocol.Session
	var pinned []usage
	residentSlots, slots := 0, 0
	for _, w := range in.Workers {
		a := w.Admission
		id := a.Session
		rows := in.Demand.Included[id]
		if a.ClaimsStopped {
			if id.Worker.Source == protocol.Spot {
				d.FinishingSlots += total(rows)
			}
			continue
		}
		m := matching.Member{Capacity: a.Effective, Occupied: occupied(w, rows)}
		slots += a.Effective.Slots
		if id.Worker.Source == protocol.Resident {
			residentSlots += a.Effective.Slots
			residents = append(residents, m)
		} else {
			spots = append(spots, m)
			ids = append(ids, id)
			pinned = append(pinned, rows...)
		}
	}
	target := s.total - d.FinishingSlots
	d.TargetSlots = max(in.MinSlots, target)
	if s.scalar {
		d.SpotQuota = max(0, target-residentSlots)
		budget := d.SpotQuota
		for i, id := range ids {
			n := min(budget, spots[i].Capacity.Slots)
			d.Quotas[id] = SessionQuota{Total: n}
			budget -= n
		}
	} else {
		// 常驻先承接未绑定的工作。剩余空槽可降低竞价上限，但不迁移竞价上的在途任务。
		needs := slices.Concat(s.open, pinned)
		r, err := in.Match(needs, residents)
		if err != nil {
			return fit{}, err
		}
		quota := make(map[protocol.Route]int)
		for _, u := range r.Unmatched {
			quota[u.Route] += u.Slots
			d.SpotQuota += u.Slots
		}
		for _, u := range s.open {
			if n := quota[u.Route]; n > 0 {
				d.RouteQuotas = append(d.RouteQuotas, usage{Route: u.Route, Slots: n})
			}
		}
		// 本机额度包含仍在执行的工作。已满的共享槽不能在其他路由再次分配。
		for i, id := range ids {
			q := SessionQuota{}
			for _, u := range in.Demand.Included[id] {
				held := min(quota[u.Route], u.Slots)
				quota[u.Route] -= held
				// 降额时原执行可以继续收尾，但不能签出超出本机上限的新额度。
				n := min(held, spots[i].Capacity.Slots-q.Total)
				if n > 0 {
					q.ByRoute = append(q.ByRoute, usage{Route: u.Route, Slots: n})
					q.Total += n
				}
			}
			d.Quotas[id] = q
		}
		var left []usage
		for _, u := range s.open {
			if n := quota[u.Route]; n > 0 {
				left = append(left, usage{Route: u.Route, Slots: n})
			}
		}
		assigned, err := in.Match(left, spots)
		if err != nil {
			return fit{}, err
		}
		for i, id := range ids {
			q := d.Quotas[id]
			for _, u := range assigned.Assigned[i] {
				q.Total += u.Slots
				j := slices.IndexFunc(q.ByRoute, func(x usage) bool { return x.Route == u.Route })
				if j < 0 {
					q.ByRoute = append(q.ByRoute, u)
				} else {
					q.ByRoute[j].Slots += u.Slots
				}
			}
			// 心跳可能还报告一个在采样前已经提交的任务。它占用了匹配时的
			// 本地空槽，却不在数据库的在途数中。单路由剩余额度覆盖全部
			// 竞价槽时保留该槽的总许可，避免瞬间撤权。许可包含占用，
			// Worker 和领取事务仍各自扣除在途，不据此增加本地空闲或减少采购缺口。
			c := spots[i].Capacity
			if q.Total < c.Slots && len(s.open) == 1 && len(d.RouteQuotas) == 1 && d.SpotQuota >= slots-residentSlots &&
				len(c.Routes) == 1 && c.Routes[0] == d.RouteQuotas[0].Route && len(c.TypeLimits) == 0 &&
				len(spots[i].Occupied) == 1 && spots[i].Occupied[0].Route == c.Routes[0] {
				q = SessionQuota{Total: c.Slots, ByRoute: []usage{{Route: c.Routes[0], Slots: c.Slots}}}
			}
			d.Quotas[id] = q
		}
		d.MissingByRoute = assigned.Unmatched
	}
	d.MissingSlots = max(total(d.MissingByRoute), d.TargetSlots-slots)
	return fit{decision: d, spots: len(spots), slots: slots}, nil
}

func (f fit) enough(minSpots int) bool {
	return f.decision.MissingSlots == 0 && f.spots >= minSpots
}

func (f fit) improves(prior fit, minSpots int) bool {
	return f.decision.MissingSlots < prior.decision.MissingSlots ||
		total(f.decision.MissingByRoute) < total(prior.decision.MissingByRoute) ||
		prior.spots < minSpots && f.spots > prior.spots
}
