package integration

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func deployOne(t *testing.T, e engine.Engine, q *testkit.Queue, cfg engine.PoolConfig, cloud provider.Provider, options ...func(*engine.PoolConfig, *engine.PoolDependencies)) (engine.NodeView, protocol.Build) {
	t.Helper()
	build := protocol.Build{DeploymentID: "test-v1", Version: "1", SHA256: strings.Repeat("a", 64), OS: "linux", Arch: "amd64"}
	cfg.Spot = &engine.SpotConfig{
		Deployment: deploy.Deployment{ReadyTimeout: 500 * time.Millisecond, MaxConsecutiveFailures: 1, Artifact: deploy.Artifact{
			Build: build, ObjectKey: "worker", SizeBytes: 10, Versions: protocol.Versions{Min: 1, Max: 1}, Types: []protocol.TaskType{def.Type}}},
		Scaling: engine.ScalingPolicy{MaxSpotNodes: 1, Windows: engine.ScalingWindows{RequiredSamples: 1}}}
	scheduler, err := task.SchedulerFor(q)
	if err != nil {
		t.Fatal(err)
	}
	profile := provider.Profile{Scope: provider.Scope{Provider: "fake", Account: "local", Region: "r"}, Candidates: []provider.Candidate{
		{Key: "small", Slots: 1, Zone: "zone", MachineType: "cpu", OS: "linux", Arch: "amd64", Bid: provider.Bid{Mode: provider.PlatformDefault}}}}
	deps := engine.PoolDependencies{Queue: scheduler, Providers: []engine.ProviderBinding{{Profile: profile, Provider: cloud}}}
	for _, opt := range options {
		opt(&cfg, &deps)
	}
	apply(t, e, cfg, deps)
	q.Submit([]byte("7"))
	until(t, e, func(v engine.PoolView) bool { return len(v.Nodes) == 1 && v.Nodes[0].Instance != nil })
	return view(t, e).Nodes[0], build
}

func TestFailedDeploymentStopsPurchases(t *testing.T) {
	for _, reason := range []string{"deployment_failed", "deployment_timeout"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, q, _, cfg, shutdown := setup(t)
				defer shutdown()
				cloud := &testkit.Cloud{}
				n, build := deployOne(t, e, q, cfg, cloud)
				ctx := context.Background()
				// 常驻登记没有竞价节点归属，不能借用其它节点的实例标识。
				bad := n.Owner
				bad.NodeID = cfg.Residents[0].ID
				if e.Recycle(ctx, engine.RecycleRequest{Owner: bad, Instance: *n.Instance}) == nil || cloud.Terminates.Load() != 0 {
					t.Fatal("unowned instance recycled")
				}
				actor := engine.Identity{Principal: "node", Instance: n.Instance}
				r := deploy.Report{DeploymentID: build.DeploymentID, Instance: *n.Instance, Stage: deploy.Downloading, ObservedAt: time.Now()}
				if e.ReportDeployment(ctx, engine.Identity{Principal: "node"}, r) == nil {
					t.Fatal("unauthenticated report accepted")
				}
				if err := e.ReportDeployment(ctx, actor, r); err != nil {
					t.Fatal(err)
				}
				progress := view(t, e).Nodes[0].Deployment
				if progress == nil || progress.Stage != deploy.Downloading {
					t.Fatal("missing deployment progress")
				}
				progress.FailureCode = "external-mutation"
				if view(t, e).Nodes[0].Deployment.FailureCode != "" {
					t.Fatal("mutable deployment view")
				}
				if e.ReportDeployment(ctx, actor, r) == nil {
					t.Fatal("duplicate report advanced state")
				}
				if reason == "deployment_failed" {
					time.Sleep(time.Millisecond)
					r.ObservedAt = time.Now()
					r.Stage, r.FailureCode = deploy.Verifying, "digest_mismatch"
					if err := e.ReportDeployment(ctx, actor, r); err != nil {
						t.Fatal(err)
					}
				}
				until(t, e, func(v engine.PoolView) bool {
					return v.Nodes[0].Phase == state.Ended && slices.Contains(v.Blockers, "deployment_failures")
				})
				time.Sleep(time.Second)
				v := view(t, e)
				if v.Nodes[0].AnomalyCode != reason || v.Capacity.AllocatedSpotNodes != 0 || v.Capacity.SpotReady != 0 || cloud.Creates.Load() != 1 || cloud.Terminates.Load() != 1 || len(q.Results()) != 0 {
					t.Fatal(v)
				}
			})
		})
	}
}

type reclaimingCloud struct {
	testkit.Cloud
	released atomic.Bool
}

func (c *reclaimingCloud) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	inv, err := c.Cloud.Observe(ctx, ids)
	if c.released.Load() {
		for i := range inv.Instances {
			inv.Instances[i].State = provider.Released
		}
	}
	return inv, err
}

type reclaimingGuest struct {
	testkit.Guest
	notice atomic.Bool
}

func (g *reclaimingGuest) Interruption(context.Context) (*protocol.Interruption, error) {
	if !g.notice.Load() {
		return nil, nil
	}
	return &protocol.Interruption{ObservedAt: time.Now(), Deadline: time.Now().Add(time.Minute)}, nil
}

func TestPreemptionReturnsTaskToResident(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		cloud := &reclaimingCloud{}
		node, build := deployOne(t, e, q, cfg, cloud)
		g := &reclaimingGuest{Guest: testkit.Guest{ID: *node.Instance}}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		control := testkit.Local{Control: e, Identity: engine.Identity{Principal: "worker", Instance: node.Instance}}
		b := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Spot, Build: build, Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond, InterruptionInterval: 10 * time.Millisecond}},
			Guest: g, Control: control, Tasks: q, Handlers: []worker.Binding{worker.Bind(def, func(ctx context.Context, n int) (int, error) {
				g.notice.Store(true)
				<-ctx.Done()
				return 0, ctx.Err()
			})}}
		b.Config.Build.Version = "wrong"
		if worker.New().Run(ctx, b) == nil || view(t, e).Capacity.SpotReady != 0 {
			t.Fatal("wrong build accepted")
		}
		b.Config.Build = build
		if err := worker.New().Run(ctx, b); !errors.Is(err, worker.ErrInterrupted) {
			t.Fatal(err)
		}
		v := view(t, e)
		if v.Nodes[0].AnomalyCode != "spot_interrupted" || v.Capacity.SpotReady != 0 || v.Capacity.AllocatedSpotNodes != 1 || len(q.Results()) != 0 {
			t.Fatal(v)
		}
		// 预告时先移除可用容量，只有平台确认释放才能释放采购名额。
		g.notice.Store(false)
		if worker.New().Run(ctx, b) == nil {
			t.Fatal("interrupted worker rejoined")
		}
		resident := launch(ctx, e, q, worker.Bind(def, func(_ context.Context, n int) (int, error) { return n * n, nil }), nil, worker.Module{})
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 })
		cloud.released.Store(true)
		until(t, e, func(v engine.PoolView) bool {
			return v.Nodes[0].Phase == state.Ended && v.Capacity.AllocatedSpotNodes == 0
		})
		stop(t, e, protocol.Resident, resident)
		out := q.Results()
		if len(out) != 1 || string(out[0].Output) != "49" || out[0].Execution.ID.Session.Worker.Source != protocol.Resident || cloud.Terminates.Load() != 0 || cloud.Creates.Load() != 1 {
			t.Fatal(out)
		}
	})
}
