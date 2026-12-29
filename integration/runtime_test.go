package integration

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

var def = task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
var pool = protocol.Pool{Namespace: "test", Name: "cpu"}

func setup(t *testing.T) (engine.Engine, *testkit.Queue, *testkit.Store, engine.PoolConfig, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	q := &testkit.Queue{Ref: protocol.QueueRef{Pool: pool, Scope: "local"}, Route: protocol.Route{Queue: "jobs", Type: def.Type}}
	store := &testkit.Store{}
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: q.Ref, Routes: []protocol.Route{q.Route}}, Residents: []engine.Resident{{ID: "one", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}
	e := engine.New()
	done := make(chan error, 1)
	go func() {
		done <- e.Run(ctx, engine.Config{ControllerID: "c", Timing: engine.Timing{ReconcileInterval: 50 * time.Millisecond}}, engine.Dependencies{Store: store})
	}()
	return e, q, store, cfg, func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}
}

func apply(t *testing.T, e engine.Engine, cfg engine.PoolConfig, d engine.PoolDependencies) {
	t.Helper()
	retired, err := e.ApplyPool(context.Background(), cfg, d)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-retired.Done:
	default:
		t.Fatal("dependencies not retired")
	}
}

func view(t *testing.T, e engine.Engine) engine.PoolView {
	t.Helper()
	v, err := e.Inspect(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func until(t *testing.T, e engine.Engine, ok func(engine.PoolView) bool) {
	t.Helper()
	for range 400 {
		if ok(view(t, e)) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition never met: %+v", view(t, e))
}

func launch(ctx context.Context, e engine.Engine, q *testkit.Queue, b worker.Binding, instance *protocol.InstanceID, mod worker.Module) <-chan error {
	c := worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "one", Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond}}
	var guest worker.Guest
	if instance != nil {
		guest = testkit.Guest{ID: *instance}
		c.Source, c.ResidentID = protocol.Spot, ""
	}
	done := make(chan error, 1)
	go func() {
		done <- worker.New().Run(ctx, worker.Bindings{Config: c, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local", Instance: instance}},
			Tasks: q, Handlers: []worker.Binding{b}, Guest: guest, Module: mod})
	}()
	return done
}

func stop(t *testing.T, e engine.Engine, source protocol.Source, done <-chan error) {
	t.Helper()
	if err := e.SetIntent(context.Background(), engine.Target{Pool: pool, Source: source}, protocol.Stop); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop")
	}
}

func TestResidentThenMixed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, store, cfg, shutdown := setup(t)
		defer shutdown()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		hold := make(chan struct{})
		b := worker.Bind(def, func(ctx context.Context, n int) (int, error) {
			if n == 2 {
				select {
				case <-hold:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}
			return n * n, nil
		})
		apply(t, e, cfg, engine.PoolDependencies{})
		q.Submit([]byte("7"))
		done := launch(ctx, e, q, b, nil, worker.Module{})
		until(t, e, func(engine.PoolView) bool { return len(q.Results()) == 1 })
		if got := q.Results()[0]; string(got.Output) != "49" || got.Execution.ID.Session.Worker.Source != protocol.Resident {
			t.Fatal(got)
		}
		stop(t, e, protocol.Resident, done)
		cloud := &testkit.Cloud{}
		cfg.Spot = &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: 1, Windows: engine.ScalingWindows{
			RequiredSamples: 1, ScaleInWindow: 100 * time.Millisecond, IdleTimeout: 100 * time.Millisecond, MinUptime: time.Millisecond}}}
		cfg.Claims.ResidentResponseTimeout = time.Second
		scheduler, err := task.SchedulerFor(q)
		if err != nil {
			t.Fatal(err)
		}
		scheduler.UsesRetryPlan = true
		deps := engine.PoolDependencies{Queue: scheduler, Providers: []engine.ProviderBinding{{
			Profile: provider.Profile{Scope: provider.Scope{Provider: "fake", Account: "local", Region: "r"}, Candidates: []provider.Candidate{
				{Key: "small", Slots: 1, Zone: "zone", MachineType: "cpu", Bid: provider.Bid{Mode: provider.PlatformDefault}}}}, Provider: cloud}}}
		apply(t, e, cfg, deps)
		resident := launch(ctx, e, q, b, nil, worker.Module{})
		until(t, e, func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
		q.Submit([]byte("2"))
		until(t, e, func(v engine.PoolView) bool { return v.Workers[0].Occupied.Executing == 1 })
		if cloud.Creates.Load() != 0 {
			t.Fatal("bought while resident sufficient")
		}
		// 在本轮调度与心跳都结束后产生新样本，避免试算与上一样本共用时间戳。
		synctest.Wait()
		time.Sleep(time.Millisecond)
		synctest.Wait()
		q.Submit([]byte("3"))
		before := view(t, e)
		adm, maint, write := q.Admissions.Load(), q.Maintenance.Load(), store.Writes.Load()
		plan, err := e.Preview(ctx, pool)
		if err != nil || len(plan.Purchases) != 1 {
			t.Fatal("expected a purchase proposal", plan, err)
		}
		if cloud.Creates.Load() != 0 || q.Admissions.Load() != adm || q.Maintenance.Load() != maint ||
			store.Writes.Load() != write || view(t, e).Workers[0].Applied != before.Workers[0].Applied {
			t.Fatal("preview wrote state", plan, err)
		}
		until(t, e, func(v engine.PoolView) bool { return len(v.Nodes) == 1 && v.Nodes[0].Instance != nil })
		instance := view(t, e).Nodes[0].Instance
		spot := launch(ctx, e, q, b, instance, worker.Module{})
		until(t, e, func(engine.PoolView) bool { return len(q.Results()) == 2 })
		if got := q.Results()[1]; string(got.Output) != "9" || got.Execution.ID.Session.Worker.Source != protocol.Spot {
			t.Fatal(got)
		}
		close(hold)
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 3 && v.Capacity.AllocatedSpotNodes == 0 })
		if cloud.Creates.Load() != 1 || cloud.Terminates.Load() != 1 || q.Maintenance.Load() == 0 || q.Admissions.Load() == 0 {
			t.Fatal("missing side effects")
		}
		select {
		case err := <-spot:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("spot did not exit")
		}
		stop(t, e, protocol.Resident, resident)
	})
}

func TestDrainWhileRunningAndRecheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		apply(t, e, cfg, engine.PoolDependencies{})
		hold := make(chan struct{})
		checks := 0
		module := worker.Module{Check: func(context.Context) (worker.Health, error) { checks++; return worker.Health{Ready: checks != 2}, nil }}
		b := worker.Bind(def, func(ctx context.Context, n int) (int, error) {
			select {
			case <-hold:
				return n, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
		q.Submit([]byte("2"))
		done := launch(ctx, e, q, b, nil, module)
		until(t, e, func(v engine.PoolView) bool { return v.Workers[0].Occupied.Executing == 1 })
		target := engine.Target{Pool: pool}
		if err := e.SetIntent(ctx, target, protocol.Drain); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(v engine.PoolView) bool {
			return v.Workers[0].Phase == protocol.Draining && v.Workers[0].Applied.ClaimsStopped && !v.Workers[0].Applied.Drained
		})
		close(hold)
		until(t, e, func(v engine.PoolView) bool { return v.Workers[0].Applied.Drained })
		q.Submit([]byte("3"))
		time.Sleep(200 * time.Millisecond)
		if len(q.Results()) != 1 {
			t.Fatal("drained worker claimed")
		}
		if err := e.SetIntent(ctx, target, protocol.Run); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(engine.PoolView) bool { return len(q.Results()) == 2 })
		stop(t, e, protocol.Resident, done)
		if checks < 3 {
			t.Fatal("no health recheck")
		}
	})
}

func TestFailedUpdateKeepsPriorPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, _, _, cfg, shutdown := setup(t)
		defer shutdown()
		apply(t, e, cfg, engine.PoolDependencies{})
		bad := cfg
		bad.Residents = slices.Clone(cfg.Residents)
		bad.Residents[0].Capacity.Slots = -1
		if r, err := e.ApplyPool(context.Background(), bad, engine.PoolDependencies{}); err == nil || r.Done != nil {
			t.Fatal("bad config retired dependencies")
		}
		cfg.Residents[0].ID = "mutated"
		if view(t, e).Workers[0].Worker.ID != "one" {
			t.Fatal("caller mutation escaped")
		}
	})
}
