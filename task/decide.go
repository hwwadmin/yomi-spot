package task

import (
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// BindClaim 只为新请求绑定单份领取。查证请求没有分配权限。
func BindClaim(req ClaimRequest, window time.Duration) DecideFunc {
	if req.LookupOnly {
		return nil
	}
	return bindDecision(req.Authority, req.Routes, 1, false, window)
}

// BindPrefetch 把批量上限和许可中的预取上限同时应用到新增预取。
func BindPrefetch(req PrefetchLimit, window time.Duration) DecideFunc {
	return bindDecision(req.Authority, req.Routes, req.Limit, true, window)
}

func bindDecision(auth Authority, routes []protocol.Route, limit int, prefetch bool, window time.Duration) DecideFunc {
	routes = slices.Clone(routes)
	return func(f DispatchFacts) (DispatchPlan, error) {
		if !validFacts(f) {
			return DispatchPlan{Reason: FactsIncomplete}, errFacts
		}
		a := f.Allocation
		g := grantFor(a, auth.Session)
		if !validAllocation(a) || g == nil || g.Version != auth.GrantVersion || g.CommandVersion != auth.CommandVersion ||
			!f.At.Before(auth.ValidUntil) || !f.At.Before(g.Allowance.ExpiresAt) || window < 0 || len(routes) == 0 || limit <= 0 ||
			(auth.Mode != protocol.AtomicReservation && auth.Mode != protocol.SingleSource && auth.Mode != protocol.BoundedPrefetch) {
			return DispatchPlan{Reason: GrantInvalid}, errGrant
		}
		for _, route := range routes {
			if !slices.Contains(g.Allowance.Capacity.Routes, route) {
				return DispatchPlan{Reason: GrantInvalid}, errGrant
			}
		}
		r, err := reserve(f, a, window)
		if err != nil {
			return DispatchPlan{Reason: FactsIncomplete}, err
		}
		plan := DispatchPlan{Version: f.Version, ValidUntil: earlier(auth.ValidUntil, r.until), NextReservations: r.waiting, Reason: NoMatchingWork}
		p := g.Allowance
		c := p.Capacity
		c.Slots = p.Quota
		used := f.Occupied[g.Session]
		free, err := matching.Free(matching.Member{Capacity: c, Occupied: used})
		if err != nil {
			return DispatchPlan{Reason: FactsIncomplete}, err
		}
		room := min(limit, free.Slots)
		if prefetch {
			room = min(room, p.MaxPrefetch)
		}
		if room == 0 {
			plan.Reason = SessionFull
			return plan, nil
		}
		spot := g.Session.Worker.Source == protocol.Spot
		// 一台常驻可以接多种任务时，先领匹配给自己的路由，避免挤占专用槽。
		// 只有一份工作且多台常驻均能接时，先到的常驻也可直接领取。
		preferred := make(map[protocol.Route]int)
		for _, u := range r.assigned[g.Session] {
			if slices.Contains(routes, u.Route) {
				preferred[u.Route] += u.Slots
			}
		}
		pool, _ := counts(a.RouteQuotas)
		local, _ := counts(p.RouteQuotas)
		if spot {
			balance := a.SpotQuota
			for s, rows := range f.Occupied {
				// 撤销许可不等于确认停领。旧会话未列入 Finishing 时仍计入余额。
				if s.Worker.Source != protocol.Spot || slices.Contains(a.Finishing, s) {
					continue
				}
				for _, u := range rows {
					balance = max(0, balance-u.Slots)
					if len(a.RouteQuotas) > 0 {
						pool[u.Route] = max(0, pool[u.Route]-u.Slots)
					}
					if s == g.Session && len(p.RouteQuotas) > 0 {
						local[u.Route] = max(0, local[u.Route]-u.Slots)
					}
				}
			}
			room = min(room, balance)
			if room == 0 {
				plan.Reason = SpotQuotaFull
				return plan, nil
			}
		}
		for i, row := range f.Ready {
			route := row.Route
			if !slices.Contains(routes, route) {
				continue
			}
			var offset int64
			if spot {
				offset = min(row.Count, int64(r.slots[route]))
				r.slots[route] -= int(offset)
				if offset == row.Count {
					plan.Reason = ResidentReserved
					continue
				}
			}
			n := int(min(row.Count-offset, int64(room)))
			if len(preferred) > 0 {
				n = min(n, preferred[route])
				if n == 0 {
					continue
				}
				preferred[route] -= n
			}
			if len(a.RouteQuotas) > 0 && spot {
				n = min(n, pool[route])
			}
			if len(p.RouteQuotas) > 0 {
				n = min(n, local[route])
			}
			if n == 0 {
				plan.Reason = SpotQuotaFull
				continue
			}
			for j, l := range free.TypeLimits {
				if l.Type == route.Type {
					n = min(n, l.MaxSlots)
					free.TypeLimits[j].MaxSlots -= n
				}
			}
			if n == 0 {
				plan.Reason = SessionFull
				continue
			}
			plan.Ranges = append(plan.Ranges, PickRange{RangeIndex: i, Offset: offset, Count: n})
			plan.Limit += n
			room -= n
			if len(a.RouteQuotas) > 0 && spot {
				pool[route] -= n
			}
			if len(p.RouteQuotas) > 0 {
				local[route] -= n
			}
			if room == 0 {
				break
			}
		}
		if plan.Limit > 0 {
			plan.Reason = DispatchAllowed
		}
		return plan, nil
	}
}
