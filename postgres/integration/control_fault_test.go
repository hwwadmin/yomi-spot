package integration

import (
	"context"
	"database/sql"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/lib/pq"
)

// 只有第一次停领走丢弃真实 COMMIT 回包的连接，后续查证、续租、重试均用正常连接。
type lostPauseReply struct {
	state.Store
	fault   state.Store
	dropped atomic.Bool
}

func (s *lostPauseReply) Commit(ctx context.Context, c state.Change) (uint64, error) {
	if c.Pause != nil && c.Pause.Claims && s.dropped.CompareAndSwap(false, true) {
		return s.fault.Commit(ctx, c)
	}
	return s.Store.Commit(ctx, c)
}

func (f *fixture) residentHeartbeat(e engine.Engine) func() protocol.Command {
	t, ctx := f.t, f.ctx
	identity := engine.Identity{Principal: "local"}
	offer := protocol.Offer{Slots: 2, Types: []protocol.TaskType{def.Type}}
	reg, err := e.Register(ctx, identity, protocol.Registration{
		Pool: pool, Source: protocol.Resident, ResidentID: "r", BootID: "resident", Offer: offer,
		Versions: protocol.Versions{Min: 1, Max: 1}, Claims: f.source(f.b2, nil).Capabilities(), HeartbeatInterval: 100 * time.Millisecond,
	})
	check(t, err)
	h := protocol.Heartbeat{Session: reg.Session, Phase: protocol.Ready, Offer: offer, Applied: protocol.Acknowledgement{Version: reg.Command.Version}}
	beat := func() protocol.Command {
		t.Helper()
		h.Sequence++
		cmd, err := e.Heartbeat(ctx, identity, h)
		check(t, err)
		h.Applied.Version = cmd.Version
		return cmd
	}
	beat()
	f.until(e, "resident grant", func(v engine.PoolView) bool { return v.Capacity.ResidentReady == 1 })
	return beat
}

func residentGrant(t *testing.T, cmd protocol.Command) task.Grant {
	t.Helper()
	if cmd.Intent != protocol.Run || cmd.Permit == nil || !cmd.Permit.ExpiresAt.After(time.Now()) {
		t.Fatalf("no valid resident permit, intent=%s version=%d", cmd.Intent, cmd.Version)
	}
	return task.Grant{Session: cmd.Session, Version: cmd.Permit.GrantVersion, CommandVersion: cmd.Version, Allowance: cmd.Permit.Allowance}
}

func TestLostPauseCommitReply(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		store, err := pgstate.Open(ctx, f.state)
		check(t, err)
		connector, err := pq.NewConnector(os.Getenv("YOMI_SPOT_TEST_DSN"))
		check(t, err)
		cfg := f.state
		cfg.DB = sql.OpenDB(lostConnector{connector})
		defer cfg.DB.Close()
		fault, err := pgstate.Open(ctx, cfg)
		check(t, err)
		s := &lostPauseReply{Store: store, fault: fault}
		e, err := engine.Start(ctx, engine.Config{ControllerID: "lost-pause", Timing: engine.Timing{ReconcileInterval: 80 * time.Millisecond}}, engine.Dependencies{Store: s},
			engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 2}}}, Claims: engine.ClaimPolicy{Mode: protocol.AtomicReservation}},
			engine.PoolDependencies{Queue: f.q})
		check(t, err)
		defer e.Close()
		beat := f.residentHeartbeat(e)
		old := residentGrant(t, beat())
		before, err := store.Read(ctx, pool)
		check(t, err)
		first := e.SetClaimsPaused(ctx, pool, true)
		snap, err := store.Read(ctx, pool)
		check(t, err)
		if !s.dropped.Load() || !snap.Pause.Claims || snap.Revision != before.Revision+1 {
			t.Fatalf("fault did not follow a committed pause: %v revision=%d", first, snap.Revision)
		}
		v, err := e.Inspect(ctx, pool)
		check(t, err)
		if first != nil || !v.ClaimsPaused || v.Revision != snap.Revision {
			t.Fatalf("pause not reconciled: first=%v db=%d controller=%d paused=%t", first, snap.Revision, v.Revision, v.ClaimsPaused)
		}
		// 重试和下一次心跳之前，原许可仍在有效期内，但队列应已撤权。
		f.submit(2)
		if c, err := f.source(f.b2, nil).Claim(ctx, request(old)); err == nil || c.Execution != nil || c.Reason != task.GrantInvalid || !time.Now().Before(old.Allowance.ExpiresAt) {
			t.Fatal("old permit not withdrawn", c.Reason, err)
		}
		if cmd := beat(); cmd.Intent != protocol.Pause || cmd.Permit != nil {
			t.Fatal("worker did not stop claiming")
		}
		check(t, e.SetClaimsPaused(ctx, pool, true))
		after, err := store.Read(ctx, pool)
		check(t, err)
		if after.Revision != snap.Revision {
			t.Fatal("replayed confirmed state change", snap.Revision, after.Revision)
		}
		check(t, e.SetClaimsPaused(ctx, pool, false))
	})
}

type slowObservation struct {
	testkit.Cloud
	timeouts atomic.Int32
}

func (c *slowObservation) Observe(ctx context.Context, _ []protocol.InstanceID) (provider.Inventory, error) {
	<-ctx.Done()
	c.timeouts.Add(1)
	return provider.Inventory{}, ctx.Err()
}

func TestCloudTimeoutPreservesResidentClaims(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	store, err := pgstate.Open(ctx, f.state)
	check(t, err)
	e := engine.New()
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- e.Run(run, engine.Config{ControllerID: "cloud-delay", Timing: engine.Timing{
			ReconcileInterval: 80 * time.Millisecond, OperationTimeout: 300 * time.Millisecond, PermitDuration: 900 * time.Millisecond,
			LeaseDuration: 2 * time.Second, RenewInterval: 500 * time.Millisecond,
		}}, engine.Dependencies{Store: store})
	}()
	defer func() { cancel(); <-done }()
	cloud := &slowObservation{}
	f.mixed(e, cloud, true)
	beat := f.residentHeartbeat(e)
	original := residentGrant(t, beat())
	for i := 1; i <= 4; i++ {
		f.submit(i)
	}
	f.until(e, "spot created", func(v engine.PoolView) bool { return len(v.Nodes) > 0 && v.Nodes[0].Instance != nil })
	// 取消触发扩容的积压，避免测试心跳不主动取任务而触发常驻停滞保护。
	for i := 1; i <= 4; i++ {
		_, err := f.p.Cancel(ctx, f.refs[i])
		check(t, err)
	}
	creates := cloud.Creates.Load()
	for until := original.Allowance.ExpiresAt.Add(650 * time.Millisecond); time.Now().Before(until); {
		time.Sleep(75 * time.Millisecond)
		beat()
	}
	if cloud.timeouts.Load() < 2 || cloud.Creates.Load() != creates || cloud.Terminates.Load() != 0 {
		t.Fatal("expected repeated cloud timeouts without new writes", cloud.timeouts.Load(), cloud.Creates.Load(), cloud.Terminates.Load())
	}
	f.submit(8)
	fresh := residentGrant(t, beat())
	if fresh.Version.Epoch != original.Version.Epoch || fresh.CommandVersion <= original.CommandVersion {
		t.Fatal("grant was not refreshed in the same controller epoch")
	}
	src := f.source(f.b2, nil)
	got, err := src.Claim(ctx, request(fresh))
	check(t, err)
	if got.Execution == nil {
		t.Fatal("no execution under renewed permit")
	}
	taskResult, err := src.Commit(ctx, task.Completion{Execution: *got.Execution, Outcome: task.Succeeded, Output: []byte("64")})
	check(t, err)
	if taskResult != task.Applied {
		t.Fatal(taskResult)
	}
	f.assertResult(8, 1, 0)
}
