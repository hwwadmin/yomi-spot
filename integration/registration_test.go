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
	"github.com/hwwadmin/yomi-spot/worker"
)

type delayedInventory struct {
	testkit.Cloud
	status atomic.Int32
}

func (c *delayedInventory) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	inv, err := c.Cloud.Observe(ctx, ids)
	if len(inv.Instances) == 1 {
		switch c.status.Load() {
		case 1:
			inv.Instances[0].Owner = nil
		case 2:
			inv.Instances[0].Owner.NodeID = "other"
		case 3:
			inv.Instances[0].State = provider.Provisioning
		case 4:
			inv.Complete = false
		case 5:
			return provider.Inventory{}, errors.New("platform unavailable")
		}
	}
	return inv, err
}

func TestRegistrationWaitsForVerifiedOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		cloud := new(delayedInventory)
		node, build := deployOne(t, e, q, cfg, cloud, func(c *engine.PoolConfig, d *engine.PoolDependencies) {
			c.Spot.Deployment.ReadyTimeout = 10 * time.Second
		})
		control := testkit.Local{Control: e, Identity: engine.Identity{Principal: "node", Instance: node.Instance}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		b := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Spot, Build: build, Timing: worker.Timing{HeartbeatInterval: 20 * time.Millisecond, RegistrationTimeout: 6 * time.Second}},
			Guest: testkit.Guest{ID: *node.Instance}, Control: control, Tasks: q, Handlers: []worker.Binding{worker.Bind(def, func(ctx context.Context, n int) (int, error) { return n * n, nil })}}
		cloud.status.Store(2)
		start := time.Now()
		if err := worker.New().Run(ctx, b); err == nil || time.Since(start) > time.Second {
			t.Fatal("foreign ownership accepted or retried", err)
		}
		cloud.status.Store(1)
		done := make(chan error, 1)
		go func() { done <- worker.New().Run(ctx, b) }()
		for _, status := range []int32{1, 3, 4, 5} {
			cloud.status.Store(status)
			time.Sleep(600 * time.Millisecond)
			v := view(t, e)
			if v.Capacity.SpotReady != 0 || len(v.Workers) != 1 || len(q.Results()) != 0 {
				t.Fatal("premature registration", v)
			}
			select {
			case err := <-done:
				t.Fatal("did not retry", err)
			default:
			}
		}
		cloud.status.Store(0)
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 })
		if cloud.Creates.Load() != 1 || string(q.Results()[0].Output) != "49" {
			t.Fatal(q.Results())
		}
		stop(t, e, protocol.Spot, done)
	})
}
