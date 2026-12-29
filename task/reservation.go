package task

import (
	"math"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
)

type residentRoute struct {
	session protocol.Session
	route   protocol.Route
}

type protection struct {
	slots            map[protocol.Route]int
	assigned         map[protocol.Session][]protocol.RouteUsage
	waiting, stalled []Reservation
	until            time.Time
}

// 领取和定期复核使用同一份计算。只有新增领取的进展序号能重置仍在等待的预留。
func reserve(f DispatchFacts, a Allocation, window time.Duration) (protection, error) {
	r := protection{slots: make(map[protocol.Route]int), assigned: make(map[protocol.Session][]protocol.RouteUsage), waiting: []Reservation{}}
	var members []matching.Member
	var ids []protocol.Session
	for _, g := range a.Grants {
		used := f.Occupied[g.Session]
		if used == nil {
			return protection{}, errFacts
		}
		if !f.At.Before(g.Allowance.ExpiresAt) {
			continue
		}
		r.until = earlier(r.until, g.Allowance.ExpiresAt)
		if g.Session.Worker.Source != protocol.Resident {
			continue
		}
		c := g.Allowance.Capacity
		c.Slots = g.Allowance.Quota
		members = append(members, matching.Member{Capacity: c, Occupied: used})
		ids = append(ids, g.Session)
	}
	for _, s := range a.Finishing {
		if f.Occupied[s] == nil {
			return protection{}, errFacts
		}
	}
	if len(members) == 0 {
		return r, nil
	}
	progress := make(map[residentRoute]uint64)
	for _, p := range f.Progress {
		key := residentRoute{p.Session, p.Route}
		if _, ok := progress[key]; ok {
			return protection{}, errFacts
		}
		progress[key] = p.Sequence
	}
	prior := make(map[residentRoute]Reservation)
	for _, p := range f.Reservations {
		key := residentRoute{p.Session, p.Route}
		if _, ok := prior[key]; ok || p.Since.IsZero() || p.Since.After(f.At) || !p.Deadline.After(p.Since) || p.Slots <= 0 {
			return protection{}, errFacts
		}
		prior[key] = p
	}
	needs := make([]protocol.RouteUsage, len(f.Ready))
	for i, u := range f.Ready {
		needs[i] = protocol.RouteUsage{Route: u.Route, Slots: int(min(u.Count, int64(math.MaxInt)))}
	}
	matched, err := matching.Match(needs, members)
	if err != nil {
		return protection{}, err
	}
	for i, assigned := range matched.Assigned {
		r.assigned[ids[i]] = assigned
		for _, u := range assigned {
			if u.Slots > math.MaxInt-r.slots[u.Route] {
				return protection{}, errFacts
			}
			r.slots[u.Route] += u.Slots
			if window == 0 {
				continue
			}
			key := residentRoute{ids[i], u.Route}
			seq, ok := progress[key]
			if !ok {
				return protection{}, errFacts
			}
			p, exists := prior[key]
			if exists && seq < p.Sequence {
				return protection{}, errFacts
			}
			if !exists || seq != p.Sequence {
				p = Reservation{Session: ids[i], Route: u.Route, Sequence: seq, Since: f.At, Deadline: f.At.Add(window)}
			}
			p.Slots = u.Slots
			r.waiting = append(r.waiting, p)
		}
	}
	for _, p := range r.waiting {
		if !f.At.Before(p.Deadline) {
			r.stalled = append(r.stalled, p)
		}
	}
	return r, nil
}
