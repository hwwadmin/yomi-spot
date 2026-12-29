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
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestHTTPControllerTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store := &testkit.Store{}
	q := &testkit.Queue{Ref: protocol.QueueRef{Pool: pool, Scope: "memory"}, Route: protocol.Route{Queue: "jobs", Type: def.Type}}
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: q.Ref, Routes: []protocol.Route{q.Route}}, Residents: []engine.Resident{{ID: "one", Principal: "trusted", Capacity: protocol.Capacity{Slots: 1}}}}
	var current atomic.Value
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.Load().(http.Handler).ServeHTTP(w, r) }))
	defer server.Close()
	start := func(name string) (engine.Engine, func()) {
		e := engine.New()
		run, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- e.Run(run, engine.Config{ControllerID: name, Timing: engine.Timing{ReconcileInterval: 20 * time.Millisecond}}, engine.Dependencies{Store: store})
		}()
		apply(t, e, cfg, engine.PoolDependencies{})
		current.Store(controlhttp.Handler(e, func(r *http.Request) (engine.Identity, error) { return engine.Identity{Principal: "trusted"}, nil }))
		return e, func() { stop(); <-done }
	}
	first, shutdown := start("first")
	api, err := controlhttp.NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var prepares atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- worker.New().Run(ctx, worker.Bindings{
			Config:  worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "one", Timing: worker.Timing{HeartbeatInterval: 15 * time.Millisecond}},
			Control: api, Tasks: q, Module: worker.Module{Prepare: func(context.Context) error { prepares.Add(1); return nil }},
			Handlers: []worker.Binding{worker.Bind(def, func(ctx context.Context, n int) (int, error) {
				if n == 2 {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
						return 0, ctx.Err()
					}
				}
				return n * n, nil
			})}})
	}()
	q.Submit([]byte("2"))
	select {
	case <-ctx.Done():
		t.Fatal("job never started")
	case <-entered:
	}
	old := *view(t, first).Workers[0].Session
	if err := first.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident}, protocol.Pause); err != nil {
		t.Fatal(err)
	}
	shutdown()
	second, finish := start("second")
	defer finish()
	q.Submit([]byte("3"))
	time.Sleep(70 * time.Millisecond)
	close(release)
	until(t, second, func(v engine.PoolView) bool { return v.Workers[0].Phase == protocol.Paused })
	if len(q.Results()) != 1 {
		t.Fatal("pause lost on takeover")
	}
	if err := second.SetIntent(ctx, engine.Target{Pool: pool, Source: protocol.Resident}, protocol.Run); err != nil {
		t.Fatal(err)
	}
	until(t, second, func(v engine.PoolView) bool { return len(q.Results()) == 2 })
	stop(t, second, protocol.Resident, done)
	out := q.Results()
	newer := out[1].Execution.ID.Session
	if prepares.Load() != 1 || out[0].Execution.ID.Session != old || newer.Generation <= old.Generation || newer.ID == old.ID || string(out[0].Output) != "4" || string(out[1].Output) != "9" {
		t.Fatal("bad takeover", out)
	}
	if _, err = api.Heartbeat(ctx, protocol.Heartbeat{Session: old}); err == nil || errors.Is(err, protocol.ErrRegisterRequired) {
		t.Fatal("retired generation rejoined")
	}
}
