package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/task/tasktest"
)

type missingReceipt struct {
	task.Admission
	lost atomic.Bool
}

func (a *missingReceipt) ApplyAdmission(ctx context.Context, r task.AdmissionRequest) (task.AdmissionReceipt, error) {
	receipt, err := a.Admission.ApplyAdmission(ctx, r)
	if err == nil && len(r.Allocation.Grants) > 0 && a.lost.CompareAndSwap(false, true) {
		return task.AdmissionReceipt{}, errors.New("lost admission receipt")
	}
	return receipt, err
}

func TestLostAdmissionReceipt(t *testing.T) {
	both(t, func(f *fixture) {
		e, _ := f.runController("receipt")
		cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}
		scheduler := f.q
		proxy := &missingReceipt{Admission: scheduler.Admission}
		scheduler.Admission = proxy
		_, err := e.ApplyPool(f.ctx, cfg, engine.PoolDependencies{Queue: scheduler})
		check(f.t, err)
		f.submit(7)
		f.launch(e, nil, func(ctx context.Context, v int) (int, error) { return v * v, nil }, nil)
		f.until(e, "admission confirmed", func(v engine.PoolView) bool {
			if !proxy.lost.Load() || v.Capacity.ResidentReady != 1 {
				return false
			}
			jobs, err := f.q.Compatibility.UnfinishedTypes(f.ctx, f.routing.Queue)
			check(f.t, err)
			return len(jobs) == 0
		})
		f.assertResult(7, 1, 0)
	})
}

type offline struct{ task.Recovery }

func (offline) Recover(context.Context, task.Invalidation) error { return errors.New("offline") }

func TestRedeliverAfterTakeover(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(8)
		session := f.session("lost", protocol.Spot)
		a := f.allocation(1, 1, session)
		f.install(a)
		src := f.source(f.b2, nil)
		x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
		st, err := pgstate.Open(ctx, f.state)
		check(t, err)
		first, err := st.Acquire(ctx, pool, "initial", time.Minute)
		check(t, err)
		owner := provider.Owner{Pool: pool, NodeID: "lost", CreateOperationID: "created"}
		note := state.Notification{ID: "recover", Session: session, ReasonCode: "node_ended"}
		_, err = st.Commit(ctx, state.Change{Lease: first, QueueChange: &state.QueueChange{OperationID: "initial", To: session.Scope},
			Nodes: []state.Node{{Owner: owner, Phase: state.Ended, EndedAt: time.Now()}}, Notifications: []state.Notification{note}})
		check(t, err)
		check(t, st.Release(ctx, first))
		cfg := engine.PoolConfig{Routing: f.routing}
		for i, id := range []string{"offline", "online"} {
			e, stop := f.runController(id)
			q := f.q
			if i == 0 {
				q.Recovery = offline{q.Recovery}
			}
			_, err = e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: q})
			check(t, err)
			f.until(e, id, func(engine.PoolView) bool {
				snap, err := st.Read(ctx, pool)
				check(t, err)
				n := snap.Notifications[0]
				return n.Attempts >= i+1 && n.DeliveredAt.IsZero() == (i == 0)
			})
			stop()
			ids, err := q.Occupancy.Active(ctx, session)
			check(t, err)
			if len(ids) != 1-i {
				t.Fatal("wrong ownership during redelivery", ids)
			}
		}
		if d, err := src.Commit(ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("64")}); err != nil || d != task.Lost {
			t.Fatal(d, err)
		}
	})
}

func TestAdmissionAndScope(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(1)
		a := f.allocation(1, 1, f.session("r", protocol.Resident))
		f.install(a)
		f.install(a)
		a.RetryDelays = []time.Duration{}
		req := task.AdmissionRequest{Allocation: a}
		req.Review = task.BindReview(req, time.Now().Add(time.Minute), time.Second)
		if _, err := f.q.Admission.ApplyAdmission(ctx, req); err == nil {
			t.Fatal("same version overwritten")
		}
		src := f.source(f.b2, nil)
		r := request(a.Grants[0])
		r.Session.Scope = "different"
		if got, err := src.Claim(ctx, r); err == nil || got.Execution != nil {
			t.Fatal("cross-queue claim")
		}
		r = request(a.Grants[0])
		r.CommandVersion++
		if got, err := src.Claim(ctx, r); err == nil || got.Execution != nil {
			t.Fatal("grant identity not checked")
		}
		x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
		bad := x
		bad.Token = []byte("wrong")
		if d, err := src.Commit(ctx, task.Completion{Execution: bad, Outcome: task.Succeeded}); err != nil || d != task.Lost {
			t.Fatal(d, err)
		}
		tasktest.CommitReplay(t, ctx, src, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
		f.assertResult(1, 1, 0)
	})
}
