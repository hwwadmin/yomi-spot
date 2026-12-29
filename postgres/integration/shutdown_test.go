package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestShutdownKeepsLeaseAndResolvesCommit(t *testing.T) {
	both(t, func(f *fixture) {
		t := f.t
		ctx, cancel := context.WithTimeout(t.Context(), 16*time.Second)
		defer cancel()
		cfg := pghost.Config{Engine: engine.Config{ControllerID: "drain", Timing: engine.Timing{ReconcileInterval: 80 * time.Millisecond}}, Queue: f.b, State: f.state, Pool: engine.PoolConfig{
			Residents: []engine.Resident{{ID: "base", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}},
		}}
		var p pghost.Prepared
		var err error
		if f.p == nil {
			p, err = pghost.PrepareMapped(ctx, cfg, f.table, pgqueue.Mapping[int, int]{Definition: def})
		} else {
			cfg.Pool.Routing = f.routing
			cfg.Pool.Routing.Queue.Scope = ""
			p, err = pghost.Prepare(ctx, cfg)
		}
		check(t, err)
		check(t, p.Validate())
		ctrl, err := p.Start(ctx)
		check(t, err)
		defer ctrl.Close()
		bad := p
		bad.Pool.Retry.MaxAttempts = -1
		if bad.Validate() == nil {
			t.Fatal("accepted invalid update")
		}
		if _, err = bad.Apply(ctx, ctrl); err == nil {
			t.Fatal("applied invalid policy")
		}
		p.Pool.Retry.MaxAttempts = 4
		retired, err := p.Apply(ctx, ctrl)
		check(t, err)
		select {
		case <-retired.Done:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}

		f.submit(5)
		started, finish := make(chan struct{}), make(chan struct{})
		var calls atomic.Int32
		h := func(ctx context.Context, v int) (int, error) {
			if calls.Add(1) != 1 {
				t.Error("new work after shutdown")
				return 0, context.Canceled
			}
			child, stop := context.WithCancel(ctx)
			defer stop()
			x, ok := worker.ExecutionFrom(child)
			if !ok || !x.TryReport(child, task.Progress{Stage: "started"}) {
				t.Error("missing execution or progress")
			}
			close(started)
			select {
			case <-finish:
				return v * v, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		f.b2.LeaseDuration = 1500 * time.Millisecond
		src := f.source(f.b2, h)
		drop := &dropReply{TableSource: src, allow: make(chan struct{})}
		b := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "base", Timing: worker.Timing{HeartbeatInterval: 40 * time.Millisecond, RenewBefore: 900 * time.Millisecond}},
			Control: testkit.Local{Control: ctrl, Identity: engine.Identity{Principal: "local"}}, Tasks: drop}
		if bound, ok := src.(worker.BoundSource); ok {
			b.Tasks = boundDrop{drop, bound.Handlers()}
		} else {
			b.Handlers = []worker.Binding{worker.Bind(def, h)}
		}
		w := worker.New()
		end, shutdown := make(chan error, 1), make(chan error, 1)
		go func() { end <- w.Run(ctx, b) }()
		select {
		case <-started:
		case err := <-end:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		go func() { shutdown <- w.Shutdown(ctx) }()
		f.until(ctrl, "stopped claims with live execution", func(v engine.PoolView) bool {
			return len(v.Workers) == 1 && v.Workers[0].Applied.ClaimsStopped && v.Workers[0].Occupied.Executing == 1
		})
		f.submit(6)
		// 跨过原始执行权期限，数据库仍需接受结果。
		select {
		case err := <-end:
			t.Fatal("early exit", err)
		case <-time.After(1700 * time.Millisecond):
		}
		close(finish)
		for !drop.waiting.Load() {
			select {
			case err := <-end:
				t.Fatal("did not resolve", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
		select {
		case err := <-shutdown:
			t.Fatal("did not await commit resolution", err)
		default:
		}
		close(drop.allow)
		check(t, <-shutdown)
		check(t, <-end)
		f.assertResult(5, 1, 0)
		if calls.Load() != 1 {
			t.Fatal(calls.Load())
		}
		d, err := f.q.Demand.Sample(ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "after"})
		check(t, err)
		if len(d.Groups) != 1 || d.Groups[0].Ready != 1 || d.Groups[0].InFlight != 0 {
			t.Fatal(d.Groups)
		}
	})
}

func TestMappedSchedulerWithoutFinishRejectsDeadline(t *testing.T) {
	f := setup(t, true)
	table, err := pgqueue.SingleTable(f.ctx, f.b, pool, route.Queue, def.Type)
	check(t, err)
	table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,deadline FROM " + f.name}, nil
	}
	s, err := pgqueue.OpenMappedScheduler(f.ctx, f.b, table, pgqueue.Mapping[int, int]{Definition: def})
	check(t, err)
	f.submit(1)
	sample := func() error {
		_, err := s.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "deadline"})
		return err
	}
	check(t, sample())
	_, err = f.b.DB.Exec("UPDATE " + f.name + " SET deadline=now()+interval '1 hour'")
	check(t, err)
	if sample() == nil {
		t.Fatal("deadline silently ignored")
	}
}

func TestForcedShutdownReturnsExecution(t *testing.T) {
	f := setup(t, true)
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	ref := f.submit(4)
	e, stop := f.runController("forced")
	defer stop()
	cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "base", Principal: "app", Capacity: protocol.Capacity{Slots: 1}}}}
	_, err := e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	started := make(chan struct{})
	src := f.source(f.b2, func(ctx context.Context, v int) (int, error) {
		close(started)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	w := worker.New()
	done := make(chan error, 1)
	go func() {
		done <- w.Run(ctx, worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "base", Timing: worker.Timing{HeartbeatInterval: 40 * time.Millisecond}}, Tasks: src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "app"}}})
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	grace, expire := context.WithTimeout(ctx, 80*time.Millisecond)
	defer expire()
	if err := w.Shutdown(grace); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	m, err := pgqueue.OpenTableManager(ctx, f.b, ref.Queue)
	check(t, err)
	v, err := m.Inspect(ctx, ref.TaskID)
	check(t, err)
	h, err := m.History(ctx, ref.TaskID, 0, 10)
	check(t, err)
	if v.Active != nil || v.Status != "pending" || v.FailureCount != 0 || len(h) != 1 || h[0].EndReason != "released" {
		t.Fatal(v, h)
	}
}
