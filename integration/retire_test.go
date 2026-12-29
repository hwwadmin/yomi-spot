package integration

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type occupancy struct {
	*testkit.Queue
	busy atomic.Bool
}

func (o *occupancy) Active(context.Context, protocol.Session) ([]task.ExecutionID, error) {
	if o.busy.Load() {
		return []task.ExecutionID{{TaskID: "still_running"}}, nil
	}
	return nil, nil
}

func TestSpotRetirement(t *testing.T) {
	for _, kind := range []string{"manual_drain", "lifetime_drain", "deployment_drain", "worker_offline"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, q, _, cfg, shutdown := setup(t)
				defer shutdown()
				cloud := &testkit.Cloud{}
				reader := &occupancy{Queue: q}
				var next engine.PoolConfig
				var deps engine.PoolDependencies
				node, build := deployOne(t, e, q, cfg, cloud, func(c *engine.PoolConfig, d *engine.PoolDependencies) {
					d.Queue.Occupancy = reader
					if kind == "lifetime_drain" {
						c.Spot.Scaling.Limits = engine.ScalingLimits{MaxLifetime: 4 * time.Second, ReplacementLead: 3 * time.Second}
					}
					next, deps = *c, *d
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				release, entered := make(chan struct{}), make(chan struct{})
				go func() {
					done <- worker.New().Run(ctx, worker.Bindings{
						Config: worker.Config{Pool: pool, Source: protocol.Spot, Build: build, Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond}},
						Guest:  testkit.Guest{ID: *node.Instance}, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "worker", Instance: node.Instance}},
						Tasks: q, Handlers: []worker.Binding{worker.Bind(def, func(ctx context.Context, n int) (int, error) {
							close(entered)
							select {
							case <-release:
								return n * n, nil
							case <-ctx.Done():
								return 0, ctx.Err()
							}
						})},
					})
				}()
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("worker did not start")
				}
				reader.busy.Store(true)
				if kind == "manual_drain" {
					call := engine.RecycleRequest{Owner: node.Owner, Instance: *node.Instance}
					wrong := call
					wrong.Instance.ID = "other"
					if e.RequestRecycle(ctx, wrong) == nil {
						t.Fatal("accepted wrong instance")
					}
					if err := e.SetScalingPaused(ctx, pool, true); err != nil {
						t.Fatal(err)
					}
					for range 2 {
						if err := e.RequestRecycle(ctx, call); err != nil {
							t.Fatal(err)
						}
					}
					if e.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Spot}, protocol.Run) == nil {
						t.Fatal("overrode manual drain")
					}
					time.Sleep(100 * time.Millisecond)
					if cloud.Terminates.Load() != 0 {
						t.Fatal("terminated before drain")
					}
				}
				if kind == "deployment_drain" {
					next.Spot.Deployment.Artifact.Build.DeploymentID = "test-v2"
					next.Spot.Deployment.MaxUnavailableSlots = 1
					apply(t, e, next, deps)
				}
				if kind == "worker_offline" {
					cancel()
					<-done
					time.Sleep(19 * time.Second)
				} else {
					until(t, e, func(v engine.PoolView) bool { return v.Nodes[0].AnomalyCode == kind })
					close(release)
					until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 })
				}
				time.Sleep(2 * time.Second)
				if cloud.Terminates.Load() != 0 {
					t.Fatal("terminated occupied node")
				}
				reader.busy.Store(false)
				until(t, e, func(v engine.PoolView) bool { return cloud.Terminates.Load() == 1 })
				if view(t, e).Nodes[0].AnomalyCode != kind {
					t.Fatal(view(t, e))
				}
				if kind != "worker_offline" {
					select {
					case <-done:
					case <-time.After(time.Second):
						t.Fatal("worker not stopped")
					}
				}
			})
		})
	}
}

func TestReturnOnLocalShortage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		apply(t, e, cfg, engine.PoolDependencies{})
		var blocked atomic.Bool
		var calls atomic.Int32
		q.Submit([]byte("5"))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := launch(ctx, e, q, worker.Bind(def, func(ctx context.Context, n int) (int, error) {
			if calls.Add(1) == 1 {
				blocked.Store(true)
				return 0, worker.ErrResourceUnavailable
			}
			return n * n, nil
		}), nil, worker.Module{Check: func(context.Context) (worker.Health, error) { return worker.Health{Ready: !blocked.Load()}, nil }})
		until(t, e, func(v engine.PoolView) bool { return blocked.Load() && v.Workers[0].Phase == protocol.Checking })
		time.Sleep(time.Second)
		if len(q.Results()) != 0 || calls.Load() != 1 {
			t.Fatal("resource failure submitted or worker kept pulling")
		}
		blocked.Store(false)
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 })
		if calls.Load() != 2 || string(q.Results()[0].Output) != "25" {
			t.Fatal(q.Results())
		}
		stop(t, e, protocol.Resident, done)
	})
}
