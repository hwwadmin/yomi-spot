package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/controlhttp"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/managementhttp"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// 两个独立入口共用宿主监听。先停领后重启，新的 Worker 也必须等待解除维护。
func TestEmbeddedMaintenance(t *testing.T) {
	both(t, func(f *fixture) {
		t := f.t
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		cfg := pghost.Config{Engine: engine.Config{ControllerID: "host", Timing: engine.Timing{ReconcileInterval: 60 * time.Millisecond}}, Queue: f.b, State: f.state,
			Pool: engine.PoolConfig{StartPaused: true, Residents: []engine.Resident{{ID: "base", Principal: "app", Capacity: protocol.Capacity{Slots: 1}}},
				Retry: engine.RetryPolicy{MaxAttempts: 1}, RetryByCode: map[string]engine.RetryPolicy{"busy": {Delays: []time.Duration{50 * time.Millisecond}, MaxAttempts: 3}}}}
		cfg.State.DB = nil
		start := func() *engine.Controller {
			var c *engine.Controller
			var err error
			if f.p == nil {
				c, err = pghost.StartMapped(ctx, cfg, f.table, f.mapping)
			} else {
				cfg.Pool.Routing = f.routing
				cfg.Pool.Routing.Queue.Scope = ""
				c, err = pghost.Start(ctx, cfg)
			}
			check(t, err)
			t.Cleanup(func() { check(t, c.Close()) })
			return c
		}
		first := start()
		v, err := first.Inspect(ctx, pool)
		check(t, err)
		if !v.ClaimsPaused || !v.ScalingPaused || v.QueueScope != f.routing.Queue.Scope {
			t.Fatal(v)
		}
		check(t, first.SetMaintenance(ctx, pool, false))
		check(t, first.SetMaintenance(ctx, pool, true))
		check(t, first.SetScalingPaused(ctx, pool, false))
		if first.SetResidentMaintenance(ctx, pool, "absent", true) == nil {
			t.Fatal("unknown resident accepted")
		}
		check(t, first.SetResidentMaintenance(ctx, pool, "base", true))
		check(t, first.Close())
		if !errors.Is(first.Wait(), context.Canceled) {
			t.Fatal("unexpected lifecycle result")
		}
		cfg.Pool.StartPaused = false
		second := start()
		mux := http.NewServeMux()
		mux.Handle("/worker/", http.StripPrefix("/worker", controlhttp.Handler(second, func(*http.Request) (protocol.Identity, error) { return protocol.Identity{Principal: "app"}, nil })))
		mux.Handle("/admin/", http.StripPrefix("/admin", managementhttp.Handler(second, func(_ *http.Request, _ string, id protocol.Pool) bool { return id == pool })))
		srv := httptest.NewTLSServer(mux)
		defer srv.Close()
		admin, err := managementhttp.NewClient(srv.URL+"/admin", srv.Client())
		check(t, err)
		control, err := controlhttp.NewClient(srv.URL+"/worker", srv.Client())
		check(t, err)
		v, err = admin.Inspect(ctx, pool)
		check(t, err)
		if !v.ClaimsPaused || v.ScalingPaused || len(v.Workers) != 1 || !v.Workers[0].Maintenance {
			t.Fatal("lost operator state", v)
		}
		plan, err := admin.Preview(ctx, pool)
		check(t, err)
		if plan.Pool != pool {
			t.Fatal(plan)
		}
		check(t, admin.SetMaintenance(ctx, pool, true))
		v, err = admin.Inspect(ctx, pool)
		check(t, err)
		if !v.ScalingPaused || !v.ClaimsPaused {
			t.Fatal(v)
		}
		page, err := admin.NodeHistory(ctx, pool, "", 10)
		check(t, err)
		if len(page.Nodes) != 0 || page.Next != "" {
			t.Fatal(page)
		}

		ref := f.submit(4)
		var runs atomic.Int32
		handler := func(ctx context.Context, n int) (int, error) {
			x := ctx.(worker.ExecutionContext).Execution()
			if x.WorkerID.ID != "base" || x.TaskID != ref.TaskID || x.Attempt != int(runs.Add(1)) {
				t.Errorf("unexpected execution %+v", x)
			}
			if x.Report == nil {
				t.Error("no progress reporter")
			} else if err := x.Report(ctx, task.Progress{Stage: "compute", Completed: 1, Total: 1}); err != nil {
				t.Error(err)
			}
			if x.Attempt < 3 {
				return 0, errors.New("busy")
			}
			return n * n, nil
		}
		classify := func(error) worker.Failure { return worker.Failure{Code: "busy", Retryable: true} }
		wb := worker.Bindings{Config: worker.Config{Source: protocol.Resident, ResidentID: "base", Pool: pool, Timing: worker.Timing{HeartbeatInterval: 35 * time.Millisecond}}, Control: control}
		if f.p == nil {
			wb.Tasks, err = tableworker.OpenSingle(ctx, f.b2, f.table, f.mapping, handler, tableworker.Options{Classify: classify, Timeout: time.Minute})
			check(t, err)
		} else {
			h := worker.Bind(def, handler)
			h.Classify = classify
			wb.Handlers = []worker.Binding{h}
			wb.Tasks = f.source(f.b2, nil)
		}
		done := make(chan error, 1)
		events := make(chan worker.Event, 64)
		wb.Events = events
		go func() { done <- worker.New().Run(ctx, wb) }()
		f.until(second, "new worker paused", func(v engine.PoolView) bool {
			return len(v.Workers) == 1 && v.Workers[0].Phase == protocol.Paused && v.Workers[0].Applied.ClaimsStopped
		})
		if runs.Load() != 0 {
			t.Fatal("claimed while paused")
		}
		check(t, admin.SetMaintenance(ctx, pool, false))
		check(t, admin.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident, WorkerID: "base"}, protocol.Run))
		v, err = admin.Inspect(ctx, pool)
		check(t, err)
		if !v.Workers[0].Maintenance || v.Workers[0].Intent != protocol.Pause || v.ClaimsPaused || runs.Load() != 0 {
			t.Fatal(v)
		}
		check(t, admin.SetResidentMaintenance(ctx, pool, "base", false))
		for {
			var n int
			check(t, f.b.DB.QueryRowContext(ctx, "SELECT count(*) FROM "+f.b.Schema+".task_runtime WHERE status='succeeded' AND attempts=3 AND failure_count=2").Scan(&n))
			if n == 1 {
				break
			}
			select {
			case err := <-done:
				t.Fatal("unexpected worker exit", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err(), runs.Load())
			case <-time.After(35 * time.Millisecond):
			}
		}
		f.assertResult(4, 3, 2)
		check(t, admin.SetClaimsPaused(ctx, pool, true))
		check(t, admin.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident}, protocol.Stop))
		select {
		case err := <-done:
			check(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		close(events)
		var submitted []task.Outcome
		for ev := range events {
			if ev.Code == "committed" {
				submitted = append(submitted, ev.Outcome)
			}
		}
		if len(submitted) != 3 || submitted[0] != task.Retryable || submitted[1] != task.Retryable || submitted[2] != task.Succeeded {
			t.Fatal(submitted)
		}
	})
}

// 即使 Worker 尚未收到暂停心跳，旧许可也不能再领取。已经领取的执行可正常提交。
func TestPauseWithdrawsActiveGrant(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		e, _ := f.runController("maintenance")
		cfg := engine.PoolConfig{
			Routing:   f.routing,
			Residents: []engine.Resident{{ID: "base", Principal: "app", Capacity: protocol.Capacity{Slots: 2}}},
			Claims:    engine.ClaimPolicy{Mode: protocol.AtomicReservation, ResidentResponseTimeout: 5 * time.Second},
		}
		_, err := e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q})
		check(t, err)
		source := f.source(f.b2, nil)
		identity := engine.Identity{Principal: "app"}
		offer := protocol.Offer{Slots: 2, Types: []protocol.TaskType{def.Type}}
		reg, err := e.Register(ctx, identity, protocol.Registration{
			Pool: pool, Source: protocol.Resident, ResidentID: "base", BootID: "new",
			Versions: protocol.Versions{Min: 1, Max: 1}, Offer: offer, Claims: source.Capabilities(), HeartbeatInterval: time.Second,
		})
		check(t, err)
		hb := protocol.Heartbeat{Session: reg.Session, Sequence: 1, Phase: protocol.Ready, Offer: offer, Applied: protocol.Acknowledgement{Version: reg.Command.Version}}
		_, err = e.Heartbeat(ctx, identity, hb)
		check(t, err)
		f.until(e, "granted", func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
		hb.Sequence++
		cmd, err := e.Heartbeat(ctx, identity, hb)
		check(t, err)
		if cmd.Permit == nil {
			t.Fatal("no permit")
		}
		g := task.Grant{Session: cmd.Session, Version: cmd.Permit.GrantVersion, CommandVersion: cmd.Version, Allowance: cmd.Permit.Allowance}
		f.submit(1)
		f.submit(2)
		current, err := source.Claim(ctx, request(g))
		check(t, err)
		if current.Execution == nil {
			t.Fatal("no execution")
		}
		check(t, e.SetClaimsPaused(ctx, pool, true))
		if stale, err := source.Claim(ctx, request(g)); err == nil || stale.Execution != nil {
			t.Fatal("late claim accepted", err)
		}
		d, err := source.Commit(ctx, task.Completion{Execution: *current.Execution, Outcome: task.Succeeded, Output: []byte("1")})
		check(t, err)
		if d != task.Applied {
			t.Fatal("lost in-flight work", d)
		}
		f.assertResult(1, 1, 0)
	})
}

func TestResidentMaintenanceNewBoot(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	e, _ := f.runController("individual")
	cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "base", Principal: "app", Capacity: protocol.Capacity{Slots: 2}}}}
	_, err := e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	source := f.source(f.b2, nil)
	identity := engine.Identity{Principal: "app"}
	offer := protocol.Offer{Slots: 2, Types: []protocol.TaskType{def.Type}}
	reg := protocol.Registration{Pool: pool, Source: protocol.Resident, ResidentID: "base", BootID: "one", Versions: protocol.Versions{Min: 1, Max: 1}, Offer: offer, Claims: source.Capabilities(), HeartbeatInterval: time.Second}
	first, err := e.Register(ctx, identity, reg)
	check(t, err)
	hb := protocol.Heartbeat{Session: first.Session, Sequence: 1, Phase: protocol.Ready, Offer: offer, Applied: protocol.Acknowledgement{Version: first.Command.Version}}
	_, err = e.Heartbeat(ctx, identity, hb)
	check(t, err)
	f.until(e, "granted", func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
	hb.Sequence++
	cmd, err := e.Heartbeat(ctx, identity, hb)
	check(t, err)
	if cmd.Permit == nil {
		t.Fatal("no permit")
	}
	g := task.Grant{Session: cmd.Session, Version: cmd.Permit.GrantVersion, CommandVersion: cmd.Version, Allowance: cmd.Permit.Allowance}
	f.submit(1)
	f.submit(2)
	current, err := source.Claim(ctx, request(g))
	check(t, err)
	if current.Execution == nil {
		t.Fatal(current)
	}
	for range 2 {
		check(t, e.SetResidentMaintenance(ctx, pool, "base", true))
	}
	if x, err := source.Claim(ctx, request(g)); err == nil || x.Execution != nil {
		t.Fatal("stale permit", x)
	}
	d, err := source.Commit(ctx, task.Completion{Execution: *current.Execution, Outcome: task.Succeeded, Output: []byte("1")})
	check(t, err)
	if d != task.Applied {
		t.Fatal(d)
	}
	reg.BootID = "two"
	second, err := e.Register(ctx, identity, reg)
	check(t, err)
	if second.Command.Intent != protocol.Pause || second.Command.Permit != nil || second.Session == first.Session {
		t.Fatal(second)
	}
	check(t, e.SetResidentMaintenance(ctx, pool, "base", false))
	v, err := e.Inspect(ctx, pool)
	check(t, err)
	if v.Workers[0].Maintenance || v.ClaimsPaused || v.ScalingPaused {
		t.Fatal(v)
	}

}
