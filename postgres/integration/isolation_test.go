package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type stalledMaintenance struct {
	scope            protocol.QueueScope
	entered, release chan struct{}
	once             sync.Once
}

func (m *stalledMaintenance) Scope() protocol.QueueScope { return m.scope }
func (m *stalledMaintenance) Maintain(ctx context.Context, _ protocol.QueueRef, _ int) (task.MaintenanceReport, error) {
	m.once.Do(func() { close(m.entered) })
	select {
	case <-ctx.Done():
		return task.MaintenanceReport{}, ctx.Err()
	case <-m.release:
		return task.MaintenanceReport{}, nil
	}
}

func TestPoolIsolation(t *testing.T) {
	f := setup(t, false)
	e, stop := f.runController("isolation")
	defer stop()
	slow := &stalledMaintenance{scope: f.routing.Queue.Scope, entered: make(chan struct{}), release: make(chan struct{})}
	defer close(slow.release)
	first := f.routing
	first.Queue.Pool.Name = "slow"
	_, err := e.ApplyPool(f.ctx, engine.PoolConfig{Routing: first}, engine.PoolDependencies{Queue: task.Scheduler{Maintenance: slow}})
	check(t, err)
	select {
	case <-slow.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("no maintenance")
	}
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	_, err = e.ApplyPool(ctx, engine.PoolConfig{Routing: f.routing}, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	if v, err := e.Inspect(ctx, pool); err != nil || v.Pool != pool {
		t.Fatal(v, err)
	}
}
