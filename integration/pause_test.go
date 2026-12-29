package integration

import (
	"context"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/worker"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestPausedPreviewDoesNotBuy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, q, store, cfg, stop := setup(t)
		stop()
		ctx := t.Context()
		cloud := &testkit.Cloud{}
		cfg.Residents = nil
		cfg.StartPaused = true
		cfg.Spot = &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: 1, Windows: engine.ScalingWindows{RequiredSamples: 1}}}
		s, err := task.SchedulerFor(q)
		if err != nil {
			t.Fatal(err)
		}
		profile := provider.Profile{
			Scope:      provider.Scope{Provider: "local", Account: "demo", Region: "r"},
			Candidates: []provider.Candidate{{Key: "cpu", Zone: "z", MachineType: "s", Slots: 1, Bid: provider.Bid{Mode: provider.PlatformDefault}}},
		}
		deps := engine.PoolDependencies{Queue: s, Providers: []engine.ProviderBinding{{Provider: cloud, Profile: profile}}}
		config := engine.Config{ControllerID: "test", Timing: engine.Timing{ReconcileInterval: 50 * time.Millisecond}}
		if err = engine.ValidatePool(config, cfg, deps); err != nil {
			t.Fatal(err)
		}
		q.Submit([]byte("1"))
		e, err := engine.Start(ctx, config, engine.Dependencies{Store: store}, cfg, deps)
		if err != nil {
			t.Fatal(err)
		}
		defer e.Close()
		time.Sleep(time.Second)
		before := view(t, e)
		plan, err := e.Preview(ctx, pool)
		if err != nil || !before.ClaimsPaused || !before.ScalingPaused || len(plan.Purchases) != 1 || cloud.Creates.Load() != 0 || view(t, e).Revision != before.Revision {
			t.Fatal(plan, err, before)
		}
		if err = e.SetClaimsPaused(ctx, pool, false); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if cloud.Creates.Load() != 0 {
			t.Fatal("claims toggle enabled scaling")
		}
		if err = e.SetScalingPaused(ctx, pool, false); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(v engine.PoolView) bool { return cloud.Creates.Load() == 1 })
	})
}

func TestPauseAndResumeNeverBuyForPausedCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		ctx := t.Context()
		cloud := new(testkit.Cloud)
		cfg.Spot = &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: 2, Windows: engine.ScalingWindows{RequiredSamples: 1}}}
		s, err := task.SchedulerFor(q)
		if err != nil {
			t.Fatal(err)
		}
		profile := provider.Profile{Scope: provider.Scope{Provider: "local", Account: "demo", Region: "r"}, Candidates: []provider.Candidate{{Key: "cpu", Zone: "z", MachineType: "s", Slots: 1, Bid: provider.Bid{Mode: provider.PlatformDefault}}}}
		apply(t, e, cfg, engine.PoolDependencies{Queue: s, Providers: []engine.ProviderBinding{{Provider: cloud, Profile: profile}}})
		done := launch(ctx, e, q, worker.Bind(def, func(ctx context.Context, n int) (int, error) { return n * n, nil }), nil, worker.Module{Collect: func(context.Context) ([]protocol.Metric, error) {
			return []protocol.Metric{{Name: "volume", Unit: "bytes", Value: 42}}, nil
		}})
		until(t, e, func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
		until(t, e, func(v engine.PoolView) bool { return len(v.Workers[0].Metrics) == 1 })
		w := view(t, e).Workers[0]
		if w.MetricsAt.IsZero() {
			t.Fatal("no sample timestamp")
		}
		w.Metrics[0].Value = 0
		time.Sleep(100 * time.Millisecond)
		if view(t, e).Workers[0].Metrics[0].Value != 42 {
			t.Fatal("aliased or lost sample")
		}
		if err = e.SetClaimsPaused(ctx, pool, true); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(v engine.PoolView) bool { return v.Capacity.PausedResidentSlots == 1 })
		q.Submit([]byte("4"))
		time.Sleep(time.Second)
		plan, err := e.Preview(ctx, pool)
		if err != nil || !plan.ClaimsPaused || plan.ScalingPaused || len(plan.Purchases) != 0 || !slices.Contains(plan.Blockers, "claims_paused") || !slices.Contains(plan.Blockers, "awaiting_worker_checks") || plan.Capacity.PausedResidentSlots != 1 || cloud.Creates.Load() != 0 || len(q.Results()) > 0 {
			t.Fatal(plan, err)
		}
		if err = e.SetMaintenance(ctx, pool, true); err != nil {
			t.Fatal(err)
		}
		if v := view(t, e); !v.ClaimsPaused || !v.ScalingPaused {
			t.Fatal(v)
		}
		if err = e.SetMaintenance(ctx, pool, false); err != nil {
			t.Fatal(err)
		}
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 })
		if v := view(t, e); v.ClaimsPaused || v.ScalingPaused || cloud.Creates.Load() != 0 {
			t.Fatal("purchased while waiting for local health check", v)
		}
		stop(t, e, protocol.Resident, done)
	})
}
