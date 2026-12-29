package txqueue

import (
	"context"
	"errors"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"sync"
	"testing"
	"testing/synctest"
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
	if independent(a, nil) {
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

func TestLaneGateCancellation(t *testing.T) {
	q := protocol.QueueRef{Scope: "test"}
	for range 2 {
		release, err := takeLane(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := takeLane(ctx, q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	q.Scope = "other"
	release, err := takeLane(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	release()
}

func TestLaneBurstBoundAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := protocol.QueueRef{Scope: "burst"}
		var wg sync.WaitGroup
		in := make(chan struct{}, 600)
		out := make(chan struct{})
		for range 600 {
			wg.Go(func() {
				release, err := takeLane(t.Context(), q)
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
		if lanes.byQueue[q] != nil {
			t.Fatal("burst state retained")
		}
	})
}
