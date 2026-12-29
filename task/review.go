package task

import (
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

var (
	errGrant = errors.New("invalid allocation or grant")
	errFacts = errors.New("incomplete or conflicting dispatch facts")
)

// Clone 返回独立副本，供分配事务与回调使用。
func (next Allocation) Clone() Allocation {
	next.Grants = slices.Clone(next.Grants)
	for i, g := range next.Grants {
		a := &next.Grants[i].Allowance
		a.Capacity.Routes = slices.Clone(g.Allowance.Capacity.Routes)
		a.Capacity.TypeLimits = slices.Clone(g.Allowance.Capacity.TypeLimits)
		a.RouteQuotas = slices.Clone(g.Allowance.RouteQuotas)
	}
	next.RetryByCode = maps.Clone(next.RetryByCode)
	for code, d := range next.RetryByCode {
		next.RetryByCode[code] = slices.Clone(d)
	}
	next.RetryDelays = slices.Clone(next.RetryDelays)
	next.RouteQuotas = slices.Clone(next.RouteQuotas)
	next.Finishing = slices.Clone(next.Finishing)
	return next
}

// BindReview 将授权提议和控制权截止时间绑定到一次复核。window 为零时只分配，不检测停滞。
func BindReview(request AdmissionRequest, validUntil time.Time, window time.Duration) ReviewFunc {
	next := request.Allocation.Clone()
	conditions := slices.Clone(request.IfStalled)
	return func(f DispatchFacts) (AdmissionPlan, error) {
		old := f.Allocation
		if !validFacts(f) || window < 0 {
			return AdmissionPlan{}, errFacts
		}
		if !f.At.Before(validUntil) || next.Queue != old.Queue || !validAllocation(next) || !validTransition(old, next) {
			return AdmissionPlan{}, errGrant
		}
		install := old.ID != next.ID
		if install && len(conditions) > 0 {
			prior, err := reserve(f, old, window)
			if err != nil {
				return AdmissionPlan{}, err
			}
			for _, want := range conditions {
				if !slices.Contains(prior.stalled, want) || grantFor(next, want.Session) != nil {
					return AdmissionPlan{}, errors.New("resident withdrawal condition changed")
				}
			}
		}
		for _, g := range next.Grants {
			if !f.At.Before(g.Allowance.ExpiresAt) {
				return AdmissionPlan{}, errGrant
			}
		}
		r, err := reserve(f, next, window)
		if err != nil {
			return AdmissionPlan{}, err
		}
		return AdmissionPlan{Independent: window == 0 || !slices.ContainsFunc(next.Grants, func(g Grant) bool { return g.Session.Worker.Source == protocol.Resident }), Install: install, ValidUntil: earlier(validUntil, r.until), Version: f.Version, Reservations: r.waiting, Stalled: r.stalled}, nil
	}
}

func grantFor(a Allocation, s protocol.Session) *Grant {
	for i := range a.Grants {
		if a.Grants[i].Session == s {
			return &a.Grants[i]
		}
	}
	return nil
}

func equalGrant(x, y Grant) bool {
	a, b := x.Allowance, y.Allowance
	return x.Session == y.Session && x.CommandVersion == y.CommandVersion && x.Version == y.Version &&
		a.Quota == b.Quota && a.MaxPrefetch == b.MaxPrefetch && a.ExpiresAt.Equal(b.ExpiresAt) &&
		a.Capacity.Slots == b.Capacity.Slots && slices.Equal(a.Capacity.Routes, b.Capacity.Routes) &&
		slices.Equal(a.Capacity.TypeLimits, b.Capacity.TypeLimits) && slices.Equal(a.RouteQuotas, b.RouteQuotas)
}

func validTransition(old, next Allocation) bool {
	if old.ID == (protocol.AllocationID{}) {
		if len(old.Grants)+len(old.Finishing)+len(old.RouteQuotas) != 0 || old.SpotQuota != 0 || old.RetryDelays != nil || len(old.RetryByCode) > 0 {
			return false
		}
	} else if !validAllocation(old) {
		return false
	}
	if next.ID.Epoch < old.ID.Epoch || next.ID.Epoch == old.ID.Epoch && next.ID.Revision < old.ID.Revision {
		return false
	}
	if old.ID == next.ID {
		return old.SpotQuota == next.SpotQuota && (old.RetryDelays == nil) == (next.RetryDelays == nil) && slices.Equal(old.RetryDelays, next.RetryDelays) && maps.EqualFunc(old.RetryByCode, next.RetryByCode, slices.Equal[[]time.Duration]) &&
			slices.Equal(old.RouteQuotas, next.RouteQuotas) && slices.Equal(old.Finishing, next.Finishing) && slices.EqualFunc(old.Grants, next.Grants, equalGrant)
	}
	previous := make(map[protocol.WorkerID]*Grant, len(old.Grants))
	for i := range old.Grants {
		previous[old.Grants[i].Session.Worker] = &old.Grants[i]
	}
	for _, g := range next.Grants {
		prev := previous[g.Session.Worker]
		if prev != nil && prev.Session != g.Session {
			if g.Session.Generation <= prev.Session.Generation {
				return false
			}
			prev = nil
		}
		if g.Version != next.ID {
			// 未变条目必须在紧邻的旧快照中仍然有效，不能重用已撤销的条目版本。
			if prev == nil || !equalGrant(*prev, g) {
				return false
			}
		} else if prev != nil && g.CommandVersion <= prev.CommandVersion {
			return false
		}
	}
	return true
}

func validSession(q protocol.QueueRef, s protocol.Session) bool {
	return s.Worker.Pool == q.Pool && s.Scope == q.Scope && s.Worker.ID != "" && s.BootID != "" && s.Generation > 0 && s.ID != "" &&
		(s.Worker.Source == protocol.Resident || s.Worker.Source == protocol.Spot)
}

func validAllocation(a Allocation) bool {
	if a.ID.Epoch == 0 || a.ID.Revision == 0 || a.Queue.Scope == "" || a.Queue.Pool.Namespace == "" || a.Queue.Pool.Name == "" || a.SpotQuota < 0 {
		return false
	}
	for code, delays := range a.RetryByCode {
		if code == "" || delays == nil {
			return false
		}
		for _, d := range delays {
			if d < 0 {
				return false
			}
		}
	}
	for _, d := range a.RetryDelays {
		if d < 0 {
			return false
		}
	}
	pool, ok := counts(a.RouteQuotas)
	if !ok {
		return false
	}
	budget := a.SpotQuota
	for _, n := range pool {
		if n > budget {
			return false
		}
		budget -= n
	}
	budget = a.SpotQuota
	seen := make(map[protocol.WorkerID]bool, len(a.Grants)+len(a.Finishing))
	var common []protocol.Route
	heterogeneous, activeSpot := false, false
	for _, g := range a.Grants {
		s, p := g.Session, g.Allowance
		if !validSession(a.Queue, s) || seen[s.Worker] || g.CommandVersion == 0 || g.Version.Epoch != a.ID.Epoch || g.Version.Revision == 0 || g.Version.Revision > a.ID.Revision ||
			p.Quota < 0 || p.Quota > p.Capacity.Slots || p.MaxPrefetch < 0 || p.ExpiresAt.IsZero() {
			return false
		}
		seen[s.Worker] = true
		if _, err := matching.Free(matching.Member{Capacity: p.Capacity}); err != nil {
			return false
		}
		if common == nil {
			common = p.Capacity.Routes
		}
		heterogeneous = heterogeneous || !matching.Interchangeable(common, p.Capacity)
		if s.Worker.Source == protocol.Resident {
			if len(p.RouteQuotas) != 0 {
				return false
			}
			continue
		}
		if p.Quota > budget {
			return false
		}
		activeSpot = activeSpot || p.Quota > 0
		budget -= p.Quota
		routes, ok := counts(p.RouteQuotas)
		if !ok || len(pool) > 0 && len(routes) == 0 && p.Quota > 0 {
			return false
		}
		remaining := p.Quota
		for r, n := range routes {
			if !slices.Contains(p.Capacity.Routes, r) || n > remaining {
				return false
			}
			remaining -= n
			if len(pool) > 0 {
				if n > pool[r] {
					return false
				}
				pool[r] -= n
			}
		}
	}
	if heterogeneous && activeSpot && len(a.RouteQuotas) == 0 {
		return false
	}
	for _, s := range a.Finishing {
		if !validSession(a.Queue, s) || s.Worker.Source != protocol.Spot || seen[s.Worker] {
			return false
		}
		seen[s.Worker] = true
	}
	return true
}

func counts(usages []protocol.RouteUsage) (map[protocol.Route]int, bool) {
	if len(usages) == 0 {
		return nil, true
	}
	out := make(map[protocol.Route]int, len(usages))
	for _, u := range usages {
		if _, ok := out[u.Route]; ok || !matching.ValidRoute(u.Route) || u.Slots < 0 {
			return nil, false
		}
		out[u.Route] = u.Slots
	}
	return out, true
}

func validFacts(f DispatchFacts) bool {
	if !f.Complete || f.At.IsZero() || f.Version == "" {
		return false
	}
	for s, us := range f.Occupied {
		if !validSession(f.Allocation.Queue, s) || us == nil {
			return false
		}
		if _, ok := counts(us); !ok {
			return false
		}
	}
	for _, r := range f.Ready {
		if r.Count <= 0 || !matching.ValidRoute(r.Route) {
			return false
		}
	}
	return true
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}
