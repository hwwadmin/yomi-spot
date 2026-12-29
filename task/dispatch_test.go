package task

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestCompetingSpotClaims(t *testing.T) {
	f := facts()
	x, y := grant("x", protocol.Spot, 2), grant("y", protocol.Spot, 2)
	f.Allocation.Grants = []Grant{f.Allocation.Grants[0], x, y}
	f.Occupied[x.Session] = []protocol.RouteUsage{{Route: route, Slots: 1}}
	f.Occupied[y.Session] = []protocol.RouteUsage{}
	// 互斥区模拟任务源的读集保护，只验证 SDK 对串行化事实的裁决。
	var tx sync.Mutex
	var wg sync.WaitGroup
	for _, g := range []Grant{x, y} {
		wg.Go(func() {
			decide := BindClaim(claim(g), time.Second)
			for range 4 {
				tx.Lock()
				p, err := decide(f)
				if err != nil {
					t.Error(err)
				} else if p.Limit > 0 {
					if p.Limit != 1 || p.Ranges[0].Offset != 2 {
						t.Error("crossed reservation", p)
					}
					f.Ready[0].Count--
					us := f.Occupied[g.Session]
					if len(us) == 0 {
						us = []protocol.RouteUsage{{Route: route}}
					}
					us[0].Slots++
					f.Occupied[g.Session] = us
				}
				f.Reservations = p.NextReservations
				tx.Unlock()
			}
		})
	}
	wg.Wait()
	if f.Ready[0].Count != 2 || f.Occupied[x.Session][0].Slots != 2 || f.Occupied[y.Session][0].Slots != 2 {
		t.Fatal(f.Ready, f.Occupied)
	}
}

func claim(g Grant) ClaimRequest {
	return ClaimRequest{Authority: Authority{Session: g.Session, CommandVersion: g.CommandVersion, GrantVersion: g.Version, ValidUntil: now.Add(30 * time.Second), Mode: protocol.AtomicReservation}, RequestID: "one", Routes: g.Allowance.Capacity.Routes}
}

func TestResidentFirst(t *testing.T) {
	f := facts()
	s := f.Allocation.Grants[1]
	for i := 1; i <= 4; i++ {
		f.Occupied[s.Session] = []protocol.RouteUsage{{Route: route, Slots: i}}
		p, err := BindClaim(claim(s), 10*time.Second)(f)
		if err != nil || p.ValidUntil != now.Add(30*time.Second) || p.Version != f.Version {
			t.Fatal(p, err)
		}
		if i == 4 {
			if p.Limit != 0 || len(p.Ranges) > 0 {
				t.Fatal("quota exceeded", p)
			}
			break
		}
		if p.Limit != 1 || p.Reason != DispatchAllowed || !reflect.DeepEqual(p.Ranges, []PickRange{{Offset: 2, Count: 1}}) {
			t.Fatal(p)
		}
		f.Reservations = p.NextReservations
		f.Ready[0].Count--
	}
	f.Ready[0].Count = 1
	f.Occupied[s.Session] = []protocol.RouteUsage{}
	p, err := BindClaim(claim(s), time.Second)(f)
	if err != nil || p.Reason != ResidentReserved || p.Limit != 0 || len(p.NextReservations) != 1 {
		t.Fatal(p, err)
	}
	p, err = BindClaim(claim(f.Allocation.Grants[0]), time.Second)(f)
	if err != nil || p.Limit != 1 || p.Ranges[0].Offset != 0 {
		t.Fatal(p, err)
	}
}

func TestOrderedPrefetch(t *testing.T) {
	f := facts()
	g := &f.Allocation.Grants[1]
	g.Allowance.Capacity.Routes = []protocol.Route{route, other}
	g.Allowance.Capacity.TypeLimits = []protocol.TypeLimit{{Type: route.Type, MaxSlots: 2}}
	g.Allowance.RouteQuotas = []protocol.RouteUsage{{Route: route, Slots: 3}, {Route: other, Slots: 1}}
	f.Allocation.RouteQuotas = g.Allowance.RouteQuotas
	f.Ready = []ReadyRange{{Route: route, Count: 1}, {Route: other, Count: 3}, {Route: route, Count: 6}}
	req := PrefetchLimit{Authority: claim(*g).Authority, Routes: g.Allowance.Capacity.Routes, Limit: 4}
	p, err := BindPrefetch(req, 10*time.Second)(f)
	want := []PickRange{{RangeIndex: 1, Count: 1}, {RangeIndex: 2, Offset: 1, Count: 1}}
	if err != nil || p.Limit != 2 || !reflect.DeepEqual(p.Ranges, want) || len(p.NextReservations) != 1 || p.NextReservations[0].Slots != 2 {
		t.Fatal(p, err)
	}
	g.Allowance.MaxPrefetch = 1
	p, err = BindPrefetch(req, time.Second)(f)
	if err != nil || p.Limit != 1 {
		t.Fatal(p, err)
	}
}

func TestFlexibleResidentLeavesWorkForSpecialist(t *testing.T) {
	f := facts()
	flex, only := grant("flex", protocol.Resident, 1), grant("only", protocol.Resident, 1)
	flex.Allowance.Capacity.Routes = []protocol.Route{route, other}
	f.Allocation.Grants = []Grant{flex, only}
	f.Occupied = UsageBySession{flex.Session: {}, only.Session: {}}
	f.Ready = []ReadyRange{{Route: route, Count: 1}, {Route: other, Count: 1}}
	f.Progress = []ResidentProgress{{Session: flex.Session, Route: route}, {Session: flex.Session, Route: other}, {Session: only.Session, Route: route}}
	p, err := BindClaim(claim(flex), time.Second)(f)
	if err != nil || !reflect.DeepEqual(p.Ranges, []PickRange{{RangeIndex: 1, Count: 1}}) {
		t.Fatal(p, err)
	}
	f.Ready = f.Ready[:1]
	p, err = BindClaim(claim(only), time.Second)(f)
	if err != nil || p.Limit != 1 || p.Ranges[0].RangeIndex != 0 {
		t.Fatal(p, err)
	}
}

func TestLatestBalanceAndFinishing(t *testing.T) {
	f := facts()
	g := f.Allocation.Grants[1]
	old := grant("old", protocol.Spot, 4).Session
	f.Occupied[old] = []protocol.RouteUsage{{Route: route, Slots: 4}}
	f.Allocation.ID.Revision++
	decide := BindClaim(claim(g), time.Second)
	p, err := decide(f)
	if err != nil || p.Reason != SpotQuotaFull {
		t.Fatal(p, err)
	}
	f.Allocation.Finishing = []protocol.Session{old}
	p, err = decide(f)
	if err != nil || p.Limit != 1 {
		t.Fatal(p, err)
	}
}

func TestHeterogeneousGrantRequiresRouteBudgets(t *testing.T) {
	f := facts()
	g := &f.Allocation.Grants[1]
	g.Allowance.Capacity.Routes = []protocol.Route{route, other}
	bound := BindClaim(claim(*g), time.Second)
	if p, err := bound(f); err == nil || p.Reason != GrantInvalid {
		t.Fatal(p, err)
	}
	g.Allowance.RouteQuotas = []protocol.RouteUsage{{Route: other, Slots: 4}}
	f.Allocation.RouteQuotas = g.Allowance.RouteQuotas
	if p, err := bound(f); err != nil || p.Limit != 0 || p.Reason != SpotQuotaFull {
		t.Fatal(p, err)
	}
}

func TestDispatchRejectsInvalid(t *testing.T) {
	for name, mutate := range map[string]func(*DispatchFacts, *ClaimRequest){
		"incomplete":          func(f *DispatchFacts, _ *ClaimRequest) { f.Complete = false },
		"unknown":             func(f *DispatchFacts, r *ClaimRequest) { delete(f.Occupied, r.Session) },
		"stale":               func(_ *DispatchFacts, r *ClaimRequest) { r.GrantVersion.Epoch++ },
		"generation":          func(_ *DispatchFacts, r *ClaimRequest) { r.Session.Generation++ },
		"command":             func(_ *DispatchFacts, r *ClaimRequest) { r.CommandVersion++ },
		"scope":               func(_ *DispatchFacts, r *ClaimRequest) { r.Session.Scope = "else" },
		"cross pool":          func(_ *DispatchFacts, r *ClaimRequest) { r.Session.Worker.Pool.Name = "else" },
		"wrong route":         func(_ *DispatchFacts, r *ClaimRequest) { r.Routes = []protocol.Route{other} },
		"expired":             func(f *DispatchFacts, r *ClaimRequest) { r.ValidUntil = f.At },
		"incomplete progress": func(f *DispatchFacts, _ *ClaimRequest) { f.Progress = nil },
		"missing version":     func(f *DispatchFacts, _ *ClaimRequest) { f.Version = "" },
	} {
		t.Run(name, func(t *testing.T) {
			f := facts()
			r := claim(f.Allocation.Grants[1])
			mutate(&f, &r)
			if p, err := BindClaim(r, time.Second)(f); err == nil || len(p.Ranges) != 0 || p.NextReservations != nil {
				t.Fatal(p, err)
			}
		})
	}
	if BindClaim(ClaimRequest{LookupOnly: true}, time.Second) != nil {
		t.Fatal("lookup allowed a new claim")
	}
}
