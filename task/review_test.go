package task

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

var now = time.Unix(1700000000, 0).UTC()
var queue = protocol.QueueRef{Scope: "main", Pool: protocol.Pool{Namespace: "test", Name: "p"}}
var route = protocol.Route{Queue: "jobs", Type: protocol.TaskType{Name: "file", InputVersion: "1", OutputVersion: "1"}}
var other = protocol.Route{Queue: "jobs", Type: route.Type, Partition: "b"}
var version = protocol.AllocationID{Epoch: 1, Revision: 1}

func grant(id string, source protocol.Source, slots int) Grant {
	return Grant{
		Session: protocol.Session{Scope: queue.Scope, Worker: protocol.WorkerID{Pool: queue.Pool, Source: source, ID: id}, BootID: "boot", ID: id, Generation: 1},
		Version: version, CommandVersion: 1,
		Allowance: protocol.Allowance{Quota: slots, MaxPrefetch: slots, ExpiresAt: now.Add(time.Minute), Capacity: protocol.Capacity{Slots: slots, Routes: []protocol.Route{route}}},
	}
}

func facts() DispatchFacts {
	res, spot := grant("r", protocol.Resident, 2), grant("s", protocol.Spot, 4)
	return DispatchFacts{Version: "read1", At: now, Complete: true,
		Allocation: Allocation{Queue: queue, ID: version, SpotQuota: 4, Grants: []Grant{res, spot}},
		Ready:      []ReadyRange{{Route: route, Count: 5}}, Occupied: UsageBySession{res.Session: {}, spot.Session: {}},
		Progress: []ResidentProgress{{Session: res.Session, Route: route}},
	}
}

func TestReviewConditionalWithdrawal(t *testing.T) {
	f := facts()
	initial := f.Allocation
	f.Allocation = Allocation{Queue: queue}
	review := BindReview(AdmissionRequest{Allocation: initial}, now.Add(time.Minute), 10*time.Second)
	first, err := review(f)
	if err != nil || !first.Install || len(first.Reservations) != 1 || first.Reservations[0].Slots != 2 || first.Version != f.Version {
		t.Fatal(first, err)
	}
	f.Allocation = initial
	f.Reservations = first.Reservations
	f.At = now.Add(5 * time.Second)
	replay, err := review(f)
	if err != nil || replay.Install || len(replay.Stalled) != 0 || !reflect.DeepEqual(first.Reservations, replay.Reservations) {
		t.Fatal(replay, err)
	}
	// 只续发常驻许可，新整池版本不使另一会话的条目失效。
	renewed := initial
	renewed.ID.Revision++
	renewed.Grants = slices.Clone(initial.Grants)
	renewed.Grants[0].Version = renewed.ID
	renewed.Grants[0].CommandVersion++
	renewed.Grants[0].Allowance.ExpiresAt = now.Add(2 * time.Minute)
	f.At = now.Add(10 * time.Second)
	stalled, err := BindReview(AdmissionRequest{Allocation: renewed}, now.Add(time.Minute), time.Hour)(f)
	if err != nil || len(stalled.Stalled) != 1 || !reflect.DeepEqual(stalled.Stalled, first.Reservations) {
		t.Fatal(stalled, err)
	}
	f.Allocation = renewed
	next := renewed
	next.ID.Revision++
	next.Grants = next.Grants[1:]
	revoke := BindReview(AdmissionRequest{Allocation: next, IfStalled: stalled.Stalled}, now.Add(time.Minute), 10*time.Second)
	for _, change := range []func(*DispatchFacts){
		func(x *DispatchFacts) { x.Progress[0].Sequence++ },
		func(x *DispatchFacts) { x.Ready = nil },
		func(x *DispatchFacts) {
			x.Occupied[x.Progress[0].Session] = []protocol.RouteUsage{{Route: route, Slots: 1}}
		},
		func(x *DispatchFacts) { x.At = now.Add(9 * time.Second) },
		func(x *DispatchFacts) { x.Progress = nil },
	} {
		changed := facts()
		changed.Allocation = renewed
		changed.Reservations = f.Reservations
		changed.At = f.At
		change(&changed)
		if got, err := revoke(changed); err == nil || got.Install {
			t.Fatal("stale withdrawal", got)
		}
	}
	applied, err := revoke(f)
	if err != nil || !applied.Install || len(applied.Reservations) != 0 {
		t.Fatal(applied, err)
	}
	f.Allocation = next
	f.Reservations = nil
	if got, err := revoke(f); err != nil || got.Install {
		t.Fatal("withdrawal replay", got, err)
	}
	resurrect := renewed
	resurrect.ID.Revision = 4
	if _, err := BindReview(AdmissionRequest{Allocation: resurrect}, now.Add(time.Minute), time.Second)(f); err == nil {
		t.Fatal("revoked grant resurrected")
	}
}

func TestReviewInvalid(t *testing.T) {
	for name, mutate := range map[string]func(*Allocation){
		"wrong scope":                func(a *Allocation) { a.Queue.Scope = "else" },
		"same version other content": func(a *Allocation) { a.RetryDelays = []time.Duration{} },
		"old version":                func(a *Allocation) { a.ID.Revision = 0 },
		"grant changed in place":     func(a *Allocation) { a.ID.Revision++; a.Grants[0].Allowance.Quota-- },
		"leader changed":             func(a *Allocation) { a.ID.Epoch++ },
		"bad capacity":               func(a *Allocation) { a.Grants[0].Allowance.Quota++ },
		"duplicate":                  func(a *Allocation) { a.Grants = append(a.Grants, a.Grants[0]) },
		"conflicting ownership":      func(a *Allocation) { a.Finishing = []protocol.Session{a.Grants[1].Session} },
		"overdraw":                   func(a *Allocation) { a.SpotQuota-- },
	} {
		t.Run(name, func(t *testing.T) {
			next := facts().Allocation
			mutate(&next)
			if got, err := BindReview(AdmissionRequest{Allocation: next}, now.Add(time.Minute), time.Second)(facts()); err == nil || got.Install {
				t.Fatal(got)
			}
		})
	}
	f := facts()
	if _, err := BindReview(AdmissionRequest{Allocation: f.Allocation}, now, time.Second)(f); err == nil {
		t.Fatal("expired control lease")
	}
	f.Allocation.ID.Revision = 5
	next := facts().Allocation
	if _, err := BindReview(AdmissionRequest{Allocation: next}, now.Add(time.Minute), time.Second)(f); err == nil {
		t.Fatal("older revision")
	}
	next.ID.Epoch++
	for i := range next.Grants {
		next.Grants[i].Version = next.ID
		next.Grants[i].CommandVersion++
	}
	if got, err := BindReview(AdmissionRequest{Allocation: next}, now.Add(time.Minute), time.Second)(f); err != nil || !got.Install {
		t.Fatal(got, err)
	}
}

func TestAllocationCloneIsolated(t *testing.T) {
	a := facts().Allocation
	a.RetryDelays = []time.Duration{}
	a.RetryByCode = map[string][]time.Duration{"retry": {time.Second}}
	a.Grants[1].Allowance.RouteQuotas = []protocol.RouteUsage{{Route: route, Slots: 1}}
	copy := a.Clone()
	if !reflect.DeepEqual(a, copy) {
		t.Fatal("lost fields")
	}
	copy.Grants[0].Allowance.Capacity.Routes[0] = other
	copy.Grants[1].Allowance.RouteQuotas[0].Slots++
	copy.RetryByCode["retry"][0]++
	if a.Grants[0].Allowance.Capacity.Routes[0] != route || a.Grants[1].Allowance.RouteQuotas[0].Slots != 1 || a.RetryByCode["retry"][0] != time.Second {
		t.Fatal("nested alias")
	}
}
