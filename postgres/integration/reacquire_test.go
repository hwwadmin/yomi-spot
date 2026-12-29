package integration

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
)

// 模拟原副本续租中断且另一副本已接管。旧副本必须在新租约释放后才能重新授权。
func TestLeaseLossWithoutRestart(t *testing.T) {
	f := setup(t, true)
	store, err := pgstate.Open(f.ctx, f.state)
	check(t, err)
	e := engine.New()
	events := make(chan engine.Event, 128)
	ctx, stop := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.Run(ctx, engine.Config{ControllerID: "first", Timing: engine.Timing{
			ReconcileInterval: 60 * time.Millisecond, RenewInterval: 200 * time.Millisecond, PermitDuration: 500 * time.Millisecond, LeaseDuration: time.Second,
		}}, engine.Dependencies{Store: store, Events: events})
	}()
	t.Cleanup(func() { stop(); <-done })
	cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 2}}}}
	_, err = e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	f.launch(e, nil, nil, nil)
	v := f.until(e, "first registration", func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
	old := *v.Workers[0].Session
	check(t, e.SetScalingPaused(ctx, pool, true))
	_, err = f.state.DB.Exec("UPDATE " + f.state.Schema + ".pools SET holder='other',epoch=epoch+1,expires_at=clock_timestamp()+interval '1 minute'")
	check(t, err)
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if _, err = e.Inspect(ctx, pool); err != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err == nil {
		t.Fatal("still active despite competing owner")
	}
	if _, err = e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q}); err == nil {
		t.Fatal("overwrote another controller")
	}
	_, err = f.state.DB.Exec("UPDATE " + f.state.Schema + ".pools SET expires_at=clock_timestamp()")
	check(t, err)
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
waitForLease:
	for {
		select {
		case ev := <-events:
			if ev.Code == "lease_reacquired" {
				break waitForLease
			}
		case <-timer.C:
			t.Fatal("no reacquire without restarting the engine")
		}
	}
	v = f.until(e, "generation", func(v engine.PoolView) bool {
		return v.Capacity.ResidentReady == 1 && v.Workers[0].Session.Generation > old.Generation
	})
	if !v.ScalingPaused {
		t.Fatal("manual pause lost")
	}
	f.submit(6)
	f.until(e, "new grant", func(engine.PoolView) bool {
		var done bool
		return f.b.DB.QueryRow("SELECT done FROM "+f.name+" WHERE n=6").Scan(&done) == nil && done
	})
	f.assertResult(6, 1, 0)
}
