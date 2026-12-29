// Command minimal 在一个进程内装配引擎、常驻 Worker 和本地测试队列。
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func main() {
	if err := run(); err != nil {
		panic(err)
	}
}

func run() error {
	definition := task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
	handler := worker.Bind(definition, func(_ context.Context, n int) (int, error) { return n * n, nil })
	pool := protocol.Pool{Namespace: "example", Name: "cpu"}
	q := &testkit.Queue{Ref: protocol.QueueRef{Pool: pool, Scope: "local"}, Route: protocol.Route{Queue: "jobs", Type: definition.Type}}
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: q.Ref, Routes: []protocol.Route{q.Route}},
		Residents: []engine.Resident{{ID: "one", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	controller := engine.New()
	engineDone := make(chan error, 1)
	go func() {
		engineDone <- controller.Run(ctx, engine.Config{ControllerID: "example", Timing: engine.Timing{ReconcileInterval: 20 * time.Millisecond}}, engine.Dependencies{Store: &testkit.Store{}})
	}()
	defer func() { cancel(); <-engineDone }()
	if _, err := controller.ApplyPool(ctx, cfg, engine.PoolDependencies{}); err != nil {
		return err
	}
	q.Submit([]byte("7"))
	done := make(chan error, 1)
	go func() {
		done <- worker.New().Run(ctx, worker.Bindings{
			Config:  worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "one", Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond}},
			Control: testkit.Local{Control: controller, Identity: engine.Identity{Principal: "local"}}, Tasks: q, Handlers: []worker.Binding{handler},
		})
	}()
	for {
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Millisecond):
			if results := q.Results(); len(results) > 0 {
				fmt.Println(string(results[0].Output))
				if err := controller.SetIntent(ctx, engine.Target{Pool: pool}, protocol.Stop); err != nil {
					cancel()
					<-done
					return err
				}
				return <-done
			}
		}
	}
}
