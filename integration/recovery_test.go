package integration

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type failedTermination struct {
	testkit.Cloud
	requests []provider.TerminateRequest
	foreign  atomic.Bool
	reject   atomic.Bool
}

func (c *failedTermination) Terminate(ctx context.Context, r provider.TerminateRequest) (provider.Result, error) {
	c.requests = append(c.requests, r)
	if c.reject.Load() {
		return provider.Result{Status: provider.Rejected, Failure: provider.AccessDenied}, errors.New("denied")
	}
	if len(c.requests) == 1 {
		return provider.Result{Status: provider.Uncertain, RetryAfter: 7 * time.Second}, errors.New("unknown")
	}
	return c.Cloud.Terminate(ctx, r)
}

func (c *failedTermination) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	v, err := c.Cloud.Observe(ctx, ids)
	if c.foreign.Load() && len(v.Instances) > 0 {
		v.Instances[0].Owner.NodeID = "foreign"
	}
	return v, err
}

func TestVerifiedTerminationRetry(t *testing.T) {
	for _, mode := range []string{"lost", "rejected"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, q, _, cfg, shutdown := setup(t)
				defer shutdown()
				c := &failedTermination{}
				c.reject.Store(mode == "rejected")
				n, _ := deployOne(t, e, q, cfg, c)
				until(t, e, func(v engine.PoolView) bool { return v.Nodes[0].TerminationAttempts == 1 })
				r := engine.RecycleRequest{Owner: n.Owner, Instance: *n.Instance}
				if e.Recycle(t.Context(), r) == nil {
					t.Fatal("ignored cooldown")
				}
				time.Sleep(4 * time.Second)
				synctest.Wait()
				if len(c.requests) != 1 {
					t.Fatal("early retry")
				}
				c.foreign.Store(true)
				time.Sleep(5 * time.Second)
				synctest.Wait()
				if len(c.requests) != 1 || e.Recycle(t.Context(), r) == nil {
					t.Fatal("foreign instance recycled")
				}
				c.foreign.Store(false)
				if c.reject.Load() {
					time.Sleep(time.Second)
					if !view(t, e).Nodes[0].NeedsAttention || len(c.requests) != 1 {
						t.Fatal("permanent rejection retried")
					}
					c.reject.Store(false)
					if err := e.Recycle(t.Context(), r); err != nil {
						t.Fatal(err)
					}
				}
				until(t, e, func(v engine.PoolView) bool { return v.Nodes[0].Phase == state.Ended })
				if len(c.requests) != 2 || c.requests[0] != c.requests[1] || c.Terminates.Load() != 1 {
					t.Fatal("retry changed operation", c.requests)
				}
			})
		})
	}
}

func TestWorkerHealthAndMetricEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		q := &testkit.Queue{Ref: protocol.QueueRef{Pool: pool, Scope: "local"}, Route: protocol.Route{Queue: "jobs", Type: def.Type}}
		store := &testkit.Store{}
		cfg := engine.PoolConfig{Routing: task.Routing{Queue: q.Ref, Routes: []protocol.Route{q.Route}}, Residents: []engine.Resident{{ID: "one", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}
		events := make(chan engine.Event, 2)
		e := engine.New()
		go e.Run(ctx, engine.Config{ControllerID: "observe", Timing: engine.Timing{ReconcileInterval: 50 * time.Millisecond}}, engine.Dependencies{Store: store, Events: events})
		apply(t, e, cfg, engine.PoolDependencies{})
		done := launch(ctx, e, q, worker.Bind(def, func(_ context.Context, n int) (int, error) { return n, nil }), nil, worker.Module{
			Check: func(context.Context) (worker.Health, error) { return worker.Health{ReasonCode: "disk_busy"}, nil },
			Collect: func(context.Context) ([]protocol.Metric, error) {
				return []protocol.Metric{{Name: "available", Value: 2}}, nil
			},
		})
		until(t, e, func(v engine.PoolView) bool {
			return len(v.Workers) > 0 && v.Workers[0].ReasonCode == "disk_busy" && len(events) > 0
		})
		have := false
		for range 3 {
			var ev engine.Event
			select {
			case ev = <-events:
			case <-time.After(time.Second):
				t.Fatal("missing health event")
			}
			if ev.Code == "heartbeat" && ev.ReasonCode == "disk_busy" && len(ev.Metrics) == 1 && ev.Metrics[0].Name == "available" {
				have = true
				break
			}
		}
		if !have {
			t.Fatal("missing metric")
		}
		stop(t, e, protocol.Resident, done)
	})
}

type stalledResident struct {
	*testkit.Queue
	healthy atomic.Bool
}

func (q *stalledResident) Claim(ctx context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	if !q.healthy.Load() {
		return task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}, nil
	}
	return q.Queue.Claim(ctx, r)
}
func TestStalledResidentResumesWithoutClearingManualPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		scheduler, err := task.SchedulerFor(q)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Claims = engine.ClaimPolicy{Mode: protocol.AtomicReservation, ResidentResponseTimeout: 500 * time.Millisecond}
		apply(t, e, cfg, engine.PoolDependencies{Queue: scheduler})
		src := &stalledResident{Queue: q}
		q.Submit([]byte("8"))
		done := make(chan error, 1)
		go func() {
			done <- worker.New().Run(ctx, worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "one", Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond}},
				Tasks: src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local"}},
				Handlers: []worker.Binding{worker.Bind(def, func(ctx context.Context, n int) (int, error) { return n * n, nil })}})
		}()
		until(t, e, func(v engine.PoolView) bool {
			return v.Workers[0].Phase == protocol.Paused && v.Workers[0].ReasonCode == "resident_stalled"
		})
		src.healthy.Store(true)
		until(t, e, func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 && len(q.Results()) == 1 })
		if err = e.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident}, protocol.Pause); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(v engine.PoolView) bool { return v.Workers[0].Phase == protocol.Paused })
		q.Submit([]byte("4"))
		time.Sleep(2 * time.Second)
		if len(q.Results()) != 1 || view(t, e).Workers[0].Intent != protocol.Pause {
			t.Fatal("manual pause lost")
		}
		stop(t, e, protocol.Resident, done)
	})
}

func TestPendingTerminationSurvivesControllerRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, q, store, cfg, shutdown := setup(t)
		c := new(failedTermination)
		var saved engine.PoolConfig
		var deps engine.PoolDependencies
		deployOne(t, first, q, cfg, c, func(pc *engine.PoolConfig, d *engine.PoolDependencies) { saved, deps = *pc, *d })
		until(t, first, func(v engine.PoolView) bool { return v.Nodes[0].TerminationAttempts == 1 })
		shutdown()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		next := engine.New()
		go next.Run(ctx, engine.Config{ControllerID: "replacement", Timing: engine.Timing{ReconcileInterval: 50 * time.Millisecond}}, engine.Dependencies{Store: store})
		apply(t, next, saved, deps)
		time.Sleep(6 * time.Second)
		if v := view(t, next); v.Nodes[0].TerminationAttempts != 1 || v.Capacity.AllocatedSpotNodes != 1 {
			t.Fatal(v)
		}
		until(t, next, func(v engine.PoolView) bool { return v.Nodes[0].Phase == state.Ended })
		if len(c.requests) != 2 || c.requests[0] != c.requests[1] || c.Creates.Load() != 1 {
			t.Fatal("lost operation identity")
		}
	})
}
