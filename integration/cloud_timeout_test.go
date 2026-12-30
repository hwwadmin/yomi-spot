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
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type timeoutInventory struct {
	testkit.Cloud
	slow     atomic.Bool
	timeouts atomic.Int32
}

func (c *timeoutInventory) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	if !c.slow.Load() {
		return c.Cloud.Observe(ctx, ids)
	}
	<-ctx.Done()
	c.timeouts.Add(1)
	return provider.Inventory{}, ctx.Err()
}

type deadlineDemand struct{ task.DemandSource }

func (q deadlineDemand) Sample(ctx context.Context, r task.SampleRequest) (task.Demand, error) {
	if err := ctx.Err(); err != nil {
		return task.Demand{}, err
	}
	return q.DemandSource.Sample(ctx, r)
}

// 云查询一直用满超时，常驻骨架仍须跨过许可和控制租约周期接单、确认换版。
func TestResidentRunsThroughCloudTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, q, _, cfg, shutdown := setup(t)
		defer shutdown()
		cloud := new(timeoutInventory)
		deployOne(t, e, q, cfg, cloud, func(c *engine.PoolConfig, d *engine.PoolDependencies) {
			c.Spot.Deployment.ReadyTimeout = 2 * time.Minute
			d.Queue.Demand = deadlineDemand{d.Queue.Demand}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := launch(ctx, e, q, worker.Bind(def, func(_ context.Context, n int) (int, error) { return n * n, nil }), nil, worker.Module{})
		until(t, e, func(v engine.PoolView) bool { return len(q.Results()) == 1 && v.Capacity.ResidentReady == 1 })
		first := q.Results()[0].Execution.ID.Session
		cloud.slow.Store(true)
		for i := 2; i <= 4; i++ {
			time.Sleep(engine.DefaultPermitDuration)
			q.Submit([]byte("8"))
			for range 40 {
				if len(q.Results()) == i {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			got := q.Results()
			if len(got) != i || got[i-1].Execution.ID.Session != first || string(got[i-1].Output) != "64" {
				t.Fatalf("resident failed after %d timeouts: completed=%d want=%d", cloud.timeouts.Load(), len(got), i)
			}
		}
		if cloud.timeouts.Load() < 3 || cloud.Creates.Load() != 1 || cloud.Terminates.Load() != 0 {
			t.Fatal("unexpected cloud operations")
		}
		cloud.slow.Store(false)
		time.Sleep(engine.DefaultReconcileInterval + time.Second)
		stop(t, e, protocol.Resident, done)
	})
}
