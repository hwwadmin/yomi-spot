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
	"github.com/hwwadmin/yomi-spot/state"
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

type blocking struct{ started, release, armed chan struct{} }

func (*blocking) Scope() protocol.QueueScope { return "db" }
func (x *blocking) Maintain(ctx context.Context, _ protocol.QueueRef, _ int) (task.MaintenanceReport, error) {
	if x.armed != nil {
		select {
		case <-x.armed:
		default:
			return task.MaintenanceReport{}, nil
		}
	}
	select {
	case <-x.started:
		return task.MaintenanceReport{}, nil
	default:
		close(x.started)
	}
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

func TestStableHeartbeatDuringMaintenance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e := engine.New()
		go e.Run(ctx, engine.Config{ControllerID: "controller", Timing: engine.Timing{MaintenanceInterval: time.Second}}, engine.Dependencies{Store: &testkit.Store{}})
		m := &blocking{armed: make(chan struct{}), started: make(chan struct{}), release: make(chan struct{})}
		if _, err := e.ApplyPool(ctx, config(), engine.PoolDependencies{Queue: task.Scheduler{Maintenance: m}}); err != nil {
			t.Fatal(err)
		}
		who := engine.Identity{Principal: "alice"}
		r := protocol.Registration{Pool: key, Source: protocol.Resident, ResidentID: "worker", BootID: "a", Versions: protocol.Versions{Min: 1, Max: 1}, Offer: protocol.Offer{Types: []protocol.TaskType{job}, Slots: 1}, HeartbeatInterval: time.Second}
		first, err := e.Register(ctx, who, r)
		if err != nil {
			t.Fatal(err)
		}
		h := protocol.Heartbeat{Session: first.Session, Sequence: 1, Offer: r.Offer, Phase: protocol.Ready}
		if _, err = e.Heartbeat(ctx, who, h); err != nil {
			t.Fatal(err)
		}
		close(m.armed)
		<-m.started
		probe, finish := context.WithTimeout(ctx, 50*time.Millisecond)
		defer finish()
		h.Sequence++
		if _, err = e.Heartbeat(probe, who, h); err != nil {
			t.Fatal(err)
		}
		if _, err = e.Heartbeat(probe, who, h); err == nil || probe.Err() != nil {
			t.Fatal("sequence check skipped", err)
		}
		h.Sequence++
		if _, err = e.Heartbeat(probe, engine.Identity{Principal: "other"}, h); err == nil || probe.Err() != nil {
			t.Fatal("identity check skipped", err)
		}
		close(m.release)
	})
}

type rejectSessions struct {
	testkit.Store
	writes int
}

func (s *rejectSessions) Commit(ctx context.Context, c state.Change) (uint64, error) {
	if len(c.Sessions) > 0 {
		s.writes++
		if s.writes == 1 {
			return 0, errors.New("no commit")
		}
	}
	return s.Store.Commit(ctx, c)
}

func TestRegisterBatchPublishesOnlyCommittedSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &rejectSessions{}
		e := engine.New()
		go e.Run(ctx, engine.Config{ControllerID: "controller"}, engine.Dependencies{Store: store})
		c := config()
		second := c.Residents[0]
		second.ID = "second"
		c.Residents = append(c.Residents, second)
		if _, err := e.ApplyPool(ctx, c, engine.PoolDependencies{}); err != nil {
			t.Fatal(err)
		}
		for pass := range 2 {
			results := make(chan bool, 2)
			for _, res := range c.Residents {
				go func() {
					r := protocol.Registration{Pool: key, Source: protocol.Resident, ResidentID: res.ID, BootID: "boot", Versions: protocol.Versions{Min: 1, Max: 1}, Offer: protocol.Offer{Types: []protocol.TaskType{job}, Slots: 1}, HeartbeatInterval: time.Second}
					got, err := e.Register(ctx, engine.Identity{Principal: "alice"}, r)
					if err != nil && got.Session.ID != "" {
						t.Error("uncommitted session returned")
					}
					results <- err == nil && got.Session.Generation == 1
				}()
			}
			for range 2 {
				if <-results != (pass == 1) {
					t.Fatal("batch result", pass)
				}
			}
			if store.writes != pass+1 {
				t.Fatal("did not batch", store.writes)
			}
		}
	})
}
