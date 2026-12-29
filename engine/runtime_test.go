package engine_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var job = protocol.TaskType{Name: "work", InputVersion: "1", OutputVersion: "1"}
var key = protocol.Pool{Namespace: "local", Name: "p"}

func config() engine.PoolConfig {
	return engine.PoolConfig{Routing: task.Routing{Queue: protocol.QueueRef{Scope: "db", Pool: key}, Routes: []protocol.Route{{Queue: "q", Type: job}}},
		Residents: []engine.Resident{{ID: "worker", Principal: "alice", Capacity: protocol.Capacity{Slots: 2}}}}
}

func TestFirstApplyWaitsForRun(t *testing.T) {
	for _, which := range []string{"ready", "failed", "canceled"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := engine.New()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				applied := make(chan error, 1)
				go func() { _, err := e.ApplyPool(ctx, config(), engine.PoolDependencies{}); applied <- err }()
				synctest.Wait()
				if len(applied) > 0 {
					t.Fatal("returned before Run")
				}
				if which == "canceled" {
					cancel()
					if !errors.Is(<-applied, context.Canceled) {
						t.Fatal("not canceled")
					}
					return
				}
				done := make(chan error, 1)
				d := engine.Dependencies{}
				if which == "ready" {
					d.Store = &testkit.Store{}
				}
				go func() { done <- e.Run(ctx, engine.Config{ControllerID: "controller"}, d) }()
				if (which == "ready") != (<-applied == nil) {
					t.Fatal("unexpected readiness")
				}
				cancel()
				<-done
				if _, err := e.ApplyPool(context.Background(), config(), engine.PoolDependencies{}); err == nil {
					t.Fatal("engine stopped")
				}
			})
		})
	}
}

func TestIdentitySequenceAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e := engine.New()
		go e.Run(ctx, engine.Config{ControllerID: "controller"}, engine.Dependencies{Store: &testkit.Store{}})
		if _, err := e.ApplyPool(ctx, config(), engine.PoolDependencies{}); err != nil {
			t.Fatal(err)
		}
		r := protocol.Registration{Pool: key, Source: protocol.Resident, ResidentID: "worker", BootID: "boot", Versions: protocol.Versions{Min: 1, Max: 1},
			Offer: protocol.Offer{Types: []protocol.TaskType{job}, Slots: 4}, HeartbeatInterval: time.Second}
		who := engine.Identity{Principal: "alice"}
		if _, err := e.Register(ctx, engine.Identity{Principal: "bob"}, r); err == nil {
			t.Fatal("wrong principal")
		}
		first, err := e.Register(ctx, who, r)
		if err != nil || first.Command.Permit != nil {
			t.Fatal(first, err)
		}
		replay, err := e.Register(ctx, who, r)
		if err != nil || replay.Session != first.Session {
			t.Fatal("not idempotent")
		}
		h := protocol.Heartbeat{Session: first.Session, Sequence: 2, Offer: r.Offer, Phase: protocol.Ready}
		if _, err = e.Heartbeat(ctx, who, h); err != nil {
			t.Fatal(err)
		}
		h.Sequence--
		if _, err = e.Heartbeat(ctx, who, h); err == nil {
			t.Fatal("late message")
		}
		time.Sleep(time.Second)
		h.Sequence = 3
		c, err := e.Heartbeat(ctx, who, h)
		if err != nil || c.Permit == nil || c.Permit.Quota != 2 {
			t.Fatal(c, err)
		}
		r.BootID = "new"
		newer, err := e.Register(ctx, who, r)
		if err != nil || newer.Session.Generation <= first.Session.Generation {
			t.Fatal(newer, err)
		}
		h.Sequence++
		if _, err = e.Heartbeat(ctx, who, h); err == nil {
			t.Fatal("superseded session")
		}
		r.BootID = "boot"
		if _, err = e.Register(ctx, who, r); err == nil {
			t.Fatal("old boot restored")
		}
	})
}

type blocking struct{ started, release chan struct{} }

func (*blocking) Scope() protocol.QueueScope { return "db" }
func (x *blocking) Maintain(ctx context.Context, _ protocol.QueueRef, _ int) (task.MaintenanceReport, error) {
	close(x.started)
	select {
	case <-x.release:
	case <-ctx.Done():
	}
	return task.MaintenanceReport{}, nil
}

func TestRetirementWaitsForBorrower(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e := engine.New()
		go e.Run(ctx, engine.Config{ControllerID: "controller"}, engine.Dependencies{Store: &testkit.Store{}})
		old := &blocking{started: make(chan struct{}), release: make(chan struct{})}
		if _, err := e.ApplyPool(ctx, config(), engine.PoolDependencies{Queue: task.Scheduler{Maintenance: old}}); err != nil {
			t.Fatal(err)
		}
		<-old.started
		// 已被阻塞的维护不会占住其他池的注册表查找。
		other := key
		other.Name = "other"
		probe, finish := context.WithTimeout(ctx, time.Second)
		_, err := e.Inspect(probe, other)
		finish()
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("another pool blocked", err)
		}
		retired := make(chan engine.Retirement, 1)
		go func() {
			r, err := e.ApplyPool(ctx, config(), engine.PoolDependencies{})
			if err != nil {
				t.Error(err)
			}
			retired <- r
		}()
		synctest.Wait()
		if len(retired) != 0 {
			t.Fatal("released during maintenance")
		}
		close(old.release)
		select {
		case <-(<-retired).Done:
		case <-time.After(time.Second):
			t.Fatal("not retired")
		}
	})
}
