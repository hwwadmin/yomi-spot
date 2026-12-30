package txqueue

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestIndependentAllocationProof(t *testing.T) {
	route := protocol.Route{Queue: "a"}
	s := func(id string) protocol.Session {
		return protocol.Session{ID: id, Worker: protocol.WorkerID{ID: id, Source: protocol.Spot}}
	}
	grant := func(id string) task.Grant {
		return task.Grant{Session: s(id), Allowance: protocol.Allowance{Capacity: protocol.Capacity{Slots: 1, Routes: []protocol.Route{route}}, Quota: 1}}
	}
	a := task.Allocation{Grants: []task.Grant{grant("a"), grant("b")}, SpotQuota: 2}
	busy := Attempt{Execution: task.Execution{ID: task.ExecutionID{Session: s("a")}, Route: route}}
	if !independent(a, []Attempt{busy}) || independent(a, []Attempt{busy, busy}) {
		t.Fatal("occupancy")
	}
	busy.Execution.ID.Session = s("gone")
	if independent(a, []Attempt{busy}) {
		t.Fatal("orphan")
	}
	a.SpotQuota = 1
	if independent(a, nil) {
		t.Fatal("shared ceiling")
	}
	a.SpotQuota = 2
	a.Grants[1].Session.Worker.Source = protocol.Resident
	if !independent(a, nil) {
		t.Fatal("mixed")
	}
	a.Grants[0].Session.Worker.Source = protocol.Resident
	if !independent(a, nil) {
		t.Fatal("all residents")
	}
	a.Finishing = []protocol.Session{s("old")}
	if independent(a, nil) {
		t.Fatal("finishing")
	}
	a.Finishing = nil
	a.Grants[0].Allowance.Capacity.Routes[0].Queue = "other"
	if independent(a, nil) {
		t.Fatal("different route")
	}
}

func takeLane(ctx context.Context, q laneKey) (func(), error) {
	return (DB{}).takeLane(ctx, q)
}

func TestLaneGateCancellation(t *testing.T) {
	q := protocol.QueueRef{Scope: "test"}
	for range 2 {
		release, err := takeLane(t.Context(), laneKey{queue: q, source: protocol.Spot})
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := takeLane(ctx, laneKey{queue: q, source: protocol.Spot}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	resident, err := takeLane(t.Context(), laneKey{queue: q, source: protocol.Resident})
	if err != nil {
		t.Fatal(err)
	}
	resident()
	q.Scope = "other"
	release, err := takeLane(t.Context(), laneKey{queue: q, source: protocol.Spot})
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestLaneLookupAndCanceledQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := laneKey{queue: protocol.QueueRef{Scope: "busy"}, source: protocol.Spot}
		lookup := key
		lookup.lookup = true
		hold := func(k laneKey) func() {
			t.Helper()
			release, err := takeLane(t.Context(), k)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		first, second := hold(key), hold(key)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		type result struct {
			id      int
			release func()
			err     error
		}
		got := make(chan result, 4)
		enqueue := func(ctx context.Context, k laneKey, id int) {
			go func() {
				release, err := takeLane(ctx, k)
				got <- result{id, release, err}
			}()
			synctest.Wait()
		}
		enqueue(t.Context(), key, 1)
		enqueue(ctx, key, 2)
		enqueue(t.Context(), key, 3)
		// 普通名额已用尽，查证仍可前进，但不能无限占用连接。
		receipt, otherReceipt := hold(lookup), hold(lookup)
		enqueue(t.Context(), lookup, 4)
		if len(got) != 0 {
			t.Fatal("bypassed gate")
		}
		cancel()
		if c := <-got; c.id != 2 || !errors.Is(c.err, context.Canceled) || c.release != nil {
			t.Fatal(c)
		}
		receipt()
		next := <-got
		if next.id != 4 || next.err != nil {
			t.Fatal(next)
		}
		next.release()
		otherReceipt()
		first()
		for _, id := range []int{1, 3} {
			c := <-got
			if c.id != id || c.err != nil {
				t.Fatal(c)
			}
			c.release()
		}
		second()
		lanes.Lock()
		defer lanes.Unlock()
		if lanes.byQueue[key] != nil || lanes.byQueue[lookup] != nil {
			t.Fatal("leaked queue")
		}
	})
}

func TestLaneBurstShrinksWhileBusy(t *testing.T) {
	for _, tc := range []struct {
		source protocol.Source
		want   int
	}{{protocol.Resident, 3}, {protocol.Spot, 2}} {
		synctest.Test(t, func(t *testing.T) {
			key := laneKey{queue: protocol.QueueRef{Scope: "shrink"}, source: tc.source}
			entered := make(chan func(), 128)
			for range 128 {
				go func() {
					release, err := takeLane(t.Context(), key)
					if err != nil {
						t.Error(err)
						return
					}
					entered <- release
				}()
			}
			synctest.Wait()
			if n := len(entered); n != 4 {
				t.Fatal(n)
			}
			for range 2 {
				(<-entered)()
			}
			synctest.Wait()
			if n := len(entered); n != tc.want {
				t.Errorf("%v: expected %d permits for 126 users, got %d", tc.source, tc.want, n)
			}
			for range 63 {
				(<-entered)()
			}
			synctest.Wait()
			if n := len(entered); n != 2 {
				t.Errorf("burst permits retained: %d", n)
			}
			for range 63 {
				(<-entered)()
			}
			synctest.Wait()
			lanes.Lock()
			defer lanes.Unlock()
			if lanes.byQueue[key] != nil {
				t.Fatal("burst leaked")
			}
		})
	}
}

func TestLaneBurstBoundAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := protocol.QueueRef{Scope: "burst"}
		var wg sync.WaitGroup
		in := make(chan struct{}, 600)
		out := make(chan struct{})
		for range 600 {
			wg.Go(func() {
				release, err := takeLane(t.Context(), laneKey{queue: q, source: protocol.Spot})
				if err != nil {
					t.Error(err)
					return
				}
				defer release()
				in <- struct{}{}
				<-out
			})
		}
		synctest.Wait()
		if len(in) != 8 {
			t.Errorf("bounded concurrency %d", len(in))
		}
		close(out)
		wg.Wait()
		lanes.Lock()
		defer lanes.Unlock()
		if lanes.byQueue[laneKey{queue: q, source: protocol.Spot}] != nil {
			t.Fatal("burst state retained")
		}
	})
}

func TestRecoveryAdmissionProof(t *testing.T) {
	route := protocol.Route{Queue: "only"}
	quota := func(n int) []protocol.RouteUsage { return []protocol.RouteUsage{{Route: route, Slots: n}} }
	a := task.Allocation{SpotQuota: 3, RouteQuotas: quota(3)}
	for _, id := range []string{"first", "second"} {
		s := protocol.Session{ID: id, Worker: protocol.WorkerID{Source: protocol.Spot, ID: id}}
		a.Grants = append(a.Grants, task.Grant{Session: s, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Routes: []protocol.Route{route}, Slots: 1}, Quota: 1, RouteQuotas: quota(1)}})
	}
	current := Attempt{Execution: task.Execution{Route: route, ID: task.ExecutionID{Session: a.Grants[0].Session}}}
	old := current
	old.Execution.ID.Session.ID = "old"
	if !independent(a, []Attempt{old, current}) {
		t.Fatal("one spare covers the old attempt")
	}
	if independent(a, []Attempt{old, old}) || independent(a, []Attempt{current, current}) {
		t.Fatal("double charged spare or overfilled session")
	}
	other := old
	other.Execution.Route.Queue = "different"
	if independent(a, []Attempt{other}) {
		t.Fatal("cross-route occupancy")
	}
	a.RouteQuotas = quota(2)
	if independent(a, []Attempt{old}) {
		t.Fatal("route ceiling")
	}
	a.RouteQuotas = nil
	if independent(a, []Attempt{old}) {
		t.Fatal("missing per-route ceiling")
	}
	a.RouteQuotas = quota(3)
	a.Finishing = []protocol.Session{old.Execution.ID.Session}
	if independent(a, []Attempt{old}) {
		t.Fatal("finishing requires full arbitration")
	}
}

func TestRouteBudgetProof(t *testing.T) {
	r := protocol.Route{Queue: "only"}
	a := task.Allocation{SpotQuota: 8, RouteQuotas: []protocol.RouteUsage{{Route: r, Slots: 4}}}
	for _, id := range []string{"a", "b"} {
		g := task.Grant{Session: protocol.Session{ID: id, Worker: protocol.WorkerID{ID: id, Source: protocol.Spot}}, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Routes: []protocol.Route{r}, Slots: 2}, Quota: 2, RouteQuotas: []protocol.RouteUsage{{Route: r, Slots: 2}}}}
		a.Grants = append(a.Grants, g)
	}
	if !independent(a, nil) {
		t.Fatal("single-route quota")
	}
	for name, change := range map[string]func(*task.Allocation){
		"pool":      func(a *task.Allocation) { a.RouteQuotas[0].Slots-- },
		"grant":     func(a *task.Allocation) { a.Grants[0].Allowance.RouteQuotas[0].Slots-- },
		"missing":   func(a *task.Allocation) { a.Grants[0].Allowance.RouteQuotas = nil },
		"duplicate": func(a *task.Allocation) { a.Grants[1] = a.Grants[0] },
		"other":     func(a *task.Allocation) { a.RouteQuotas[0].Route.Queue = "other" },
		"multiple":  func(a *task.Allocation) { a.RouteQuotas = append(a.RouteQuotas, protocol.RouteUsage{}) },
	} {
		b := a.Clone()
		change(&b)
		if independent(b, nil) {
			t.Error(name)
		}
	}
}
