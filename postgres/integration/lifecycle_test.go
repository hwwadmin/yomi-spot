package integration

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func (f *fixture) runController(id string) (engine.Engine, func()) {
	store, err := pgstate.Open(f.ctx, f.state)
	check(f.t, err)
	ctx, cancel := context.WithCancel(f.ctx)
	e := engine.New()
	done := make(chan error, 1)
	go func() {
		done <- e.Run(ctx, engine.Config{ControllerID: id, Timing: engine.Timing{ReconcileInterval: 80 * time.Millisecond, MaintenanceInterval: 300 * time.Millisecond}}, engine.Dependencies{Store: store})
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			f.t.Error(err)
		}
	})
	f.t.Cleanup(stop)
	return e, stop
}

func (f *fixture) mixed(e engine.Engine, cloud provider.Provider, residents bool) {
	cfg := engine.PoolConfig{Routing: f.routing, Retry: engine.RetryPolicy{InitialBackoff: 3 * time.Second},
		Spot: &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: 2, Windows: engine.ScalingWindows{
			RequiredSamples: 1, ScaleInWindow: 450 * time.Millisecond, MinUptime: time.Millisecond, IdleTimeout: 150 * time.Millisecond}}}}
	if residents {
		cfg.Residents = []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 2}}}
	}
	cfg.Claims.ResidentResponseTimeout = 4 * time.Second
	deps := engine.PoolDependencies{Queue: f.q, Providers: []engine.ProviderBinding{{Profile: provider.Profile{Scope: provider.Scope{Provider: "fake", Account: "local", Region: "r"}, Candidates: []provider.Candidate{
		{Key: "two", Slots: 2, Zone: "z", MachineType: "cpu", Bid: provider.Bid{Mode: provider.PlatformDefault}}}}, Provider: cloud}}}
	_, err := e.ApplyPool(f.ctx, cfg, deps)
	check(f.t, err)
}

func (f *fixture) until(e engine.Engine, condition string, ok func(engine.PoolView) bool) engine.PoolView {
	f.t.Helper()
	var v engine.PoolView
	for end := time.Now().Add(9 * time.Second); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		var err error
		v, err = e.Inspect(f.ctx, pool)
		check(f.t, err)
		if ok(v) {
			return v
		}
	}
	f.t.Fatalf("timeout %s, blockers=%v capacity=%+v workers=%+v", condition, v.Blockers, v.Capacity, v.Workers)
	return v
}

// 仅丢弃真实 COMMIT 后的响应，直到测试放行才用原尝试查证。
type dropReply struct {
	pgqueue.TableSource
	events  chan worker.Event
	allow   chan struct{}
	waiting atomic.Bool
	before  atomic.Bool
	after   atomic.Pointer[task.ExecutionID]
}

func (d *dropReply) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	// 先构造一次写入前故障。此时必须允许正常查证 NotApplied 并按原执行重提。
	if string(c.Output) == "25" && d.before.CompareAndSwap(false, true) {
		return task.Unknown, errors.New("before commit")
	}
	got, err := d.TableSource.Commit(ctx, c)
	if got == task.Applied && string(c.Output) == "25" {
		id := c.Execution.ID
		d.after.Store(&id)
		return task.Unknown, errors.New("response lost")
	}
	return got, err
}
func (d *dropReply) ResolveCommit(ctx context.Context, id task.ExecutionID) (task.Decision, error) {
	if committed := d.after.Load(); committed == nil || *committed != id {
		return d.TableSource.ResolveCommit(ctx, id)
	}
	d.waiting.Store(true)
	select {
	case <-ctx.Done():
		return task.Unknown, ctx.Err()
	case <-d.allow:
		return d.TableSource.ResolveCommit(ctx, id)
	}
}

type boundDrop struct {
	*dropReply
	handlers []worker.Binding
}

func (b boundDrop) Handlers() []worker.Binding { return b.handlers }

func (f *fixture) launch(e engine.Engine, instance *protocol.InstanceID, h worker.Handler[int, int], drop *dropReply) {
	ctx, cancel := context.WithCancel(f.ctx)
	cfg := worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "r", Tuning: worker.Tuning{Slots: 2}, Timing: worker.Timing{HeartbeatInterval: 30 * time.Millisecond}}
	src := f.source(f.b2, h)
	b := worker.Bindings{Tasks: src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local", Instance: instance}}}
	if instance != nil {
		cfg.Source, cfg.ResidentID = protocol.Spot, ""
		b.Guest = testkit.Guest{ID: *instance}
	}
	if f.p != nil {
		b.Handlers = []worker.Binding{worker.Bind(def, h)}
	}
	if drop != nil {
		drop.TableSource = src
		drop.events = make(chan worker.Event, 64)
		b.Events = drop.events
		b.Tasks = drop
		if bound, ok := src.(worker.BoundSource); ok {
			b.Tasks = boundDrop{drop, bound.Handlers()}
		}
	}
	b.Config = cfg
	done := make(chan error, 1)
	go func() { done <- worker.New().Run(ctx, b) }()
	f.t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				f.t.Error(err)
			}
		case <-time.After(5 * time.Second):
			f.t.Error("worker failed to stop")
		}
	})
}

func TestMixedLifecycle(t *testing.T) {
	both(t, func(f *fixture) {
		t := f.t
		e, _ := f.runController("mixed")
		cloud := &testkit.Cloud{}
		f.mixed(e, cloud, true)
		var counts [7]atomic.Int32
		var started [7]atomic.Int32
		var hold [7]chan struct{}
		for i := range hold {
			hold[i] = make(chan struct{})
		}
		handler := func(who int32) worker.Handler[int, int] {
			return func(ctx context.Context, n int) (int, error) {
				attempt := counts[n].Add(1)
				started[n].Store(who)
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-hold[n]:
				}
				if n == 4 && attempt == 1 {
					return 0, errors.New("retry once")
				}
				return n * n, nil
			}
		}
		f.launch(e, nil, handler(1), nil)
		f.until(e, "resident", func(v engine.PoolView) bool { return v.Capacity.ResidentSlots == 2 })
		f.submit(1)
		f.submit(2)
		f.until(e, "T1 T2", func(engine.PoolView) bool { return started[1].Load() == 1 && started[2].Load() == 1 })
		for n := 3; n <= 5; n++ {
			f.submit(n)
		}
		v := f.until(e, "two nodes", func(v engine.PoolView) bool {
			return len(v.Nodes) == 2 && v.Nodes[0].Instance != nil && v.Nodes[1].Instance != nil
		})
		f.launch(e, v.Nodes[0].Instance, handler(2), nil)
		f.until(e, "T3 T4", func(engine.PoolView) bool { return started[3].Load() == 2 && started[4].Load() == 2 })
		drop := &dropReply{allow: make(chan struct{})}
		unblock := sync.OnceFunc(func() { close(drop.allow) })
		defer unblock()
		f.launch(e, v.Nodes[1].Instance, handler(3), drop)
		f.until(e, "T5", func(engine.PoolView) bool { return started[5].Load() == 3 })
		close(hold[1])
		close(hold[3])
		close(hold[4])
		f.until(e, "T4 deferred", func(engine.PoolView) bool {
			d, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "probe"})
			check(t, err)
			return len(d.Groups) == 1 && d.Groups[0].InFlight == 2 && d.Groups[0].Ready == 0
		})
		f.submit(6)
		f.until(e, "T6 on resident and T5 draining", func(v engine.PoolView) bool {
			if started[6].Load() != 1 {
				return false
			}
			for _, w := range v.Workers {
				if w.Worker.ID == v.Nodes[1].Owner.NodeID && w.Applied.ClaimsStopped && w.Occupied.Executing == 1 {
					return true
				}
			}
			return false
		})
		close(hold[2])
		close(hold[6])
		close(hold[5])
		f.until(e, "committed but unresolved", func(v engine.PoolView) bool {
			if !drop.before.Load() || drop.after.Load() == nil || !drop.waiting.Load() {
				return false
			}
			d, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "probe"})
			check(t, err)
			for _, w := range v.Workers {
				if w.Worker.ID == v.Nodes[1].Owner.NodeID && w.Occupied.Unresolved > 0 && !w.Applied.Drained && len(d.Groups) == 0 {
					return true
				}
			}
			return false
		})
		if cloud.Terminates.Load() > 1 {
			t.Fatal("early release")
		}
		unknown := false
		for len(drop.events) > 0 {
			ev := <-drop.events
			if ev.Code == "committed" {
				t.Fatal("commit reported before verification", ev)
			}
			if ev.Code == "commit_unknown" {
				unknown = true
			}
		}
		if !unknown {
			t.Fatal("missing unknown decision")
		}
		unblock()
		f.until(e, "T4 completed and nodes released", func(v engine.PoolView) bool {
			if v.Capacity.AllocatedSpotNodes != 0 || v.Capacity.ResidentReady != 1 || started[4].Load() != 1 {
				return false
			}
			pending, err := f.q.Compatibility.UnfinishedTypes(f.ctx, f.routing.Queue)
			check(t, err)
			return len(pending) == 0
		})
		committed := 0
		for len(drop.events) > 0 {
			ev := <-drop.events
			if ev.Code == "committed" {
				committed++
				if ev.AttemptID != drop.after.Load().AttemptID || ev.Outcome != task.Succeeded {
					t.Fatal(ev)
				}
			}
		}
		if committed != 1 {
			t.Fatal("expected exactly one verified event", committed)
		}
		if cloud.Creates.Load() != 2 || cloud.Terminates.Load() != 2 {
			t.Fatal("unexpected operations")
		}
		for n := 1; n <= 6; n++ {
			calls := 1
			if n == 4 {
				calls = 2
			}
			if counts[n].Load() != int32(calls) {
				t.Fatal(n, counts[n].Load())
			}
			f.assertResult(n, calls, calls-1)
		}
	})
}

func TestWakeAfterZero(t *testing.T) {
	both(t, func(f *fixture) {
		e, _ := f.runController("zero")
		cloud := &testkit.Cloud{}
		f.mixed(e, cloud, false)
		for n := 1; n <= 2; n++ {
			f.submit(n)
			v := f.until(e, "wake", func(v engine.PoolView) bool { return len(v.Nodes) == n && v.Nodes[n-1].Instance != nil })
			f.launch(e, v.Nodes[n-1].Instance, func(ctx context.Context, v int) (int, error) { return v * v, nil }, nil)
			f.until(e, "zero", func(v engine.PoolView) bool { return v.Capacity.AllocatedSpotNodes == 0 })
			f.assertResult(n, 1, 0)
		}
		if cloud.Creates.Load() != 2 || cloud.Terminates.Load() != 2 {
			f.t.Fatal("duplicate purchase")
		}
	})
}
