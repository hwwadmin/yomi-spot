package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type failedAdmission struct{ *testkit.Queue }

func (failedAdmission) ApplyAdmission(context.Context, task.AdmissionRequest) (task.AdmissionReceipt, error) {
	return task.AdmissionReceipt{}, errors.New("no receipt")
}

func TestEmbeddedStartupRollback(t *testing.T) {
	ctx := t.Context()
	cfg := config()
	c := engine.Config{ControllerID: "first"}
	store := &testkit.Store{}
	deps := engine.Dependencies{Store: store}
	q := &testkit.Queue{Ref: cfg.Routing.Queue, Route: cfg.Routing.Routes[0]}
	s, err := task.SchedulerFor(q)
	if err != nil {
		t.Fatal(err)
	}
	cfg.StartPaused = true
	s.Admission = failedAdmission{q}
	if h, err := engine.Start(ctx, c, deps, cfg, engine.PoolDependencies{Queue: s}); h != nil || err == nil {
		t.Fatal("activated despite lost admission")
	}
	// 失败后应立即释放租约，且不能丢失已记录的停领请求。
	c.ControllerID = "next"
	cfg.StartPaused = false
	s.Admission = q
	h, err := engine.Start(ctx, c, deps, cfg, engine.PoolDependencies{Queue: s})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	v, err := h.Inspect(ctx, key)
	if err != nil || !v.ClaimsPaused || !v.ScalingPaused {
		t.Fatal(err, v)
	}
	if err := h.SetClaimsPaused(ctx, key, false); err != nil {
		t.Fatal(err)
	}
	cfg.StartPaused = true
	if _, err := h.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: s}); err != nil {
		t.Fatal(err)
	}
	v, err = h.Inspect(ctx, key)
	if err != nil || v.ClaimsPaused || !v.ScalingPaused {
		t.Fatal("hot reload reset maintenance", err, v)
	}
	if err = h.Close(); err != nil || !errors.Is(h.Wait(), context.Canceled) {
		t.Fatal(err)
	}
	if _, err = h.Inspect(ctx, key); err == nil {
		t.Fatal("closed controller accepted request")
	}
}

func TestValidatePoolNoSideEffects(t *testing.T) {
	cfg := config()
	cfg.Retry = engine.RetryPolicy{MaxAttempts: 4, Delays: []time.Duration{time.Second}}
	q := &testkit.Queue{Ref: cfg.Routing.Queue, Route: cfg.Routing.Routes[0]}
	s, err := task.SchedulerFor(q)
	if err != nil {
		t.Fatal(err)
	}
	s.UsesRetryPlan = true
	c := engine.Config{ControllerID: "host"}
	deps := engine.PoolDependencies{Queue: s}
	if err = engine.ValidatePool(c, cfg, deps); err != nil {
		t.Fatal(err)
	}
	if cfg.Claims.Mode != "" || cfg.Residents[0].Capacity.Routes != nil || q.Admissions.Load() != 0 {
		t.Fatal("preflight mutated inputs")
	}
	cfg.Spot = &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: 1}}
	if engine.ValidatePool(c, cfg, deps) == nil {
		t.Fatal("spot pool with no candidate")
	}
	cfg.Spot = nil
	cfg.Routing.Queue.Scope = protocol.QueueScope("wrong")
	if engine.ValidatePool(c, cfg, deps) == nil {
		t.Fatal("accepted another scope")
	}
}
