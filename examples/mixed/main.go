// Command mixed 演示一个常驻槽被占用后，竞价节点如何加入、接单并排空。
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func main() {
	if err := run(); err != nil {
		panic(err)
	}
	fmt.Println("resident 2² = 4, spot 7² = 49, spot released")
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	def := task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
	pool := protocol.Pool{Namespace: "example", Name: "mixed"}
	q := &testkit.Queue{Ref: protocol.QueueRef{Pool: pool, Scope: "demo"}, Route: protocol.Route{Queue: "jobs", Type: def.Type}}
	scheduler, err := task.SchedulerFor(q)
	if err != nil {
		return err
	}
	// 示例用内存中的制品替代镜像安装任务，生产环境由宿主验证签名并安装。
	data := []byte("square-worker-v1")
	artifact := deploy.Artifact{ObjectKey: "workers/v1/square", SizeBytes: int64(len(data)), Types: []protocol.TaskType{def.Type},
		Versions: protocol.Versions{Min: 1, Max: 1}, Build: protocol.Build{DeploymentID: "square-v1", Version: "1", OS: "linux", Arch: "amd64", SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}}
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: q.Ref, Routes: []protocol.Route{q.Route}},
		Residents: []engine.Resident{{ID: "one", Principal: "example", Capacity: protocol.Capacity{Slots: 1}}},
		Claims:    engine.ClaimPolicy{ResidentResponseTimeout: time.Second},
		Spot: &engine.SpotConfig{Deployment: deploy.Deployment{Artifact: artifact}, Scaling: engine.ScalingPolicy{MaxSpotNodes: 1,
			Windows: engine.ScalingWindows{RequiredSamples: 1, ScaleInWindow: 100 * time.Millisecond, IdleTimeout: 50 * time.Millisecond, MinUptime: time.Millisecond}}}}
	cloud := &testkit.Cloud{}
	binding := engine.ProviderBinding{Provider: cloud, Profile: provider.Profile{Scope: provider.Scope{Provider: "mock", Account: "demo", Region: "local"},
		Candidates: []provider.Candidate{{Key: "small", Zone: "zone", MachineType: "cpu", Slots: 1, OS: "linux", Arch: "amd64", Bid: provider.Bid{Mode: provider.PlatformDefault}}}}}
	e := engine.New()
	done := make(chan error, 3)
	go func() {
		done <- e.Run(ctx, engine.Config{ControllerID: "demo", Timing: engine.Timing{ReconcileInterval: 25 * time.Millisecond}}, engine.Dependencies{Store: &testkit.Store{}})
	}()
	if _, err := e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: scheduler, Providers: []engine.ProviderBinding{binding}}); err != nil {
		return err
	}
	hold := make(chan struct{})
	started := make(chan struct{}, 1)
	handler := worker.Bind(def, func(ctx context.Context, n int) (int, error) {
		if n == 2 {
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-hold:
			}
		}
		return n * n, nil
	})
	launch := func(instance *protocol.InstanceID) {
		b := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "one", Build: artifact.Build, Timing: worker.Timing{HeartbeatInterval: 15 * time.Millisecond}},
			Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "example", Instance: instance}}, Tasks: q, Handlers: []worker.Binding{handler}}
		if instance != nil {
			b.Config.Source, b.Config.ResidentID = protocol.Spot, ""
			b.Guest = testkit.Guest{ID: *instance}
		}
		go func() { done <- worker.New().Run(ctx, b) }()
	}
	launch(nil)
	var queued, booted, finished bool
	exits := 0
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			if err != nil {
				return err
			}
			exits++
		case <-started:
			q.Submit([]byte("7"))
		case <-tick.C:
			v, err := e.Inspect(ctx, pool)
			if err != nil {
				return err
			}
			if !queued && v.Capacity.ResidentReady == 1 {
				q.Submit([]byte("2"))
				queued = true
			}
			if !booted && len(v.Nodes) == 1 && v.Nodes[0].Instance != nil {
				if err = artifact.Verify(bytes.NewReader(data)); err != nil {
					return err
				}
				instance := v.Nodes[0].Instance
				if err = e.ReportDeployment(ctx, engine.Identity{Principal: "example", Instance: instance}, deploy.Report{Instance: *instance, DeploymentID: artifact.Build.DeploymentID, Stage: deploy.Starting, ObservedAt: time.Now()}); err != nil {
					return err
				}
				launch(instance)
				booted = true
			}
			results := q.Results()
			if !finished && len(results) > 0 {
				if results[0].Execution.ID.Session.Worker.Source != protocol.Spot || string(results[0].Output) != "49" {
					return errors.New("unexpected spot result")
				}
				close(hold)
				finished = true
			}
			if len(results) == 2 && v.Capacity.AllocatedSpotNodes == 0 && exits == 1 {
				if v.Capacity.ResidentReady != 1 || string(results[1].Output) != "4" || results[1].Execution.ID.Session.Worker.Source != protocol.Resident || cloud.Creates.Load() != 1 || cloud.Terminates.Load() != 1 {
					return errors.New("unexpected final state")
				}
				if err = e.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident}, protocol.Stop); err != nil {
					return err
				}
				if err = <-done; err != nil {
					return err
				}
				cancel()
				if err = <-done; !errors.Is(err, context.Canceled) {
					return err
				}
				return nil
			}
		}
	}
}
