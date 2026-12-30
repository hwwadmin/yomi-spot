package integration

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 迁入的终态任务仍可出现在业务查询里。不能在连接前丢掉终态键，
// 也不能把在途、尚未到期的重试或其他池的同名任务计入就绪数。
func TestDemandWithTerminalHistory(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,n AS weight,eligible FROM " + f.name + " WHERE n >= $1", Args: []any{1}}, nil
	}
	f.scheduler()
	for i := 1; i <= 6; i++ {
		f.submit(i)
	}
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	tx, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer tx.Rollback()
	past := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Hour)
	for i, prior := range map[int]pgqueue.PriorState{
		1: {FailureCount: 3, Outcome: task.Failed},
		2: {FailureCount: 1, RetryAt: time.Now().Add(time.Hour)},
		4: {FailureCount: 1, RetryAt: past},
	} {
		check(t, m.AdoptTx(f.ctx, tx, f.refs[i].TaskID, prior))
	}
	_, err = tx.Exec("INSERT INTO "+f.b.Schema+".jobs(pool,task_id,data,terminal) VALUES('other',$1,'{}',true)", f.refs[5].TaskID)
	check(t, err)
	_, err = tx.Exec("UPDATE " + f.name + " SET eligible=false WHERE n=6")
	check(t, err)
	check(t, tx.Commit())
	s := f.session("busy", protocol.Resident)
	a := f.allocation(1, 1, s)
	f.install(a)
	src := f.source(f.b2, nil)
	r, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if r.Execution == nil || r.Execution.ID.TaskID != f.refs[3].TaskID {
		t.Fatal(r)
	}
	idle := f.session("idle", protocol.Spot)
	sample := func(ready, weight int64) {
		t.Helper()
		d, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: protocol.NewID(), Members: []protocol.Session{s, idle}})
		check(t, err)
		if len(d.Groups) != 1 {
			t.Fatal(d)
		}
		g := d.Groups[0]
		if g.Ready != ready || g.ReadyWeight != weight || !g.OldestReadyAt.Equal(past) || g.InFlight != 1 ||
			len(d.Included[s]) != 1 || d.Included[s][0].Slots != 1 || d.Included[idle] == nil || len(d.Included[idle]) != 0 {
			t.Fatalf("inconsistent aggregate: %+v", d)
		}
	}
	sample(2, 9)
	_, err = f.b.DB.Exec("UPDATE " + f.name + " SET eligible=true WHERE n=6")
	check(t, err)
	sample(3, 15)
}

// 仅给需求采样的映射增加事务锁。确认 SQL 真正在库内等待之后，
// 同一竞价会话先报告原版，再确认已经下发的新许可，两个响应都要先于解锁。
func TestSpotAckDuringBlockedAggregate(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	sampling := f.table
	sampling.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text FROM " + f.name +
			" CROSS JOIN (SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))) gate WHERE NOT done", Args: []any{f.name}}, nil
	}
	queue, err := pgqueue.OpenMappedScheduler(f.ctx, f.b, sampling, f.mapping)
	check(t, err)
	f.q.Demand = queue.Demand
	for i := 1; i <= 16; i++ {
		f.submit(i)
	}
	e, _ := f.runController("blocked-sample")
	f.mixed(e, &testkit.Cloud{}, true)
	v := f.until(e, "spot purchased", func(v engine.PoolView) bool { return len(v.Nodes) > 0 && v.Nodes[0].Instance != nil })
	who := engine.Identity{Principal: "local", Instance: v.Nodes[0].Instance}
	offer := protocol.Offer{Slots: 2, Types: []protocol.TaskType{def.Type}}
	reg, err := e.Register(f.ctx, who, protocol.Registration{
		Pool: pool, Source: protocol.Spot, Instance: who.Instance, BootID: "spot", Offer: offer,
		Versions: protocol.Versions{Min: 1, Max: 1}, Claims: f.source(f.b2, nil).Capabilities(), HeartbeatInterval: 100 * time.Millisecond,
	})
	check(t, err)
	h := protocol.Heartbeat{Session: reg.Session, Phase: protocol.Ready, Offer: offer, Applied: protocol.Acknowledgement{Version: reg.Command.Version}}
	var issued protocol.Command
	f.until(e, "spot permit", func(engine.PoolView) bool {
		h.Sequence++
		issued, err = e.Heartbeat(f.ctx, who, h)
		check(t, err)
		return issued.Permit != nil && issued.Version > h.Applied.Version
	})

	lock, err := f.b2.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer lock.Rollback()
	var pid int
	check(t, lock.QueryRow("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(hashtextextended($1,0))", f.name).Scan(&pid))
	blocked := func() bool {
		var waiting bool
		check(t, f.b.DB.QueryRow("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE 'WITH candidates%')", pid).Scan(&waiting))
		return waiting
	}
	for until := time.Now().Add(4 * time.Second); !blocked(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(until) {
			t.Fatal("aggregate not blocked")
		}
	}
	for _, version := range []uint64{h.Applied.Version, issued.Version} {
		h.Applied.Version = version
		h.Sequence++
		ctx, cancel := context.WithTimeout(f.ctx, time.Second)
		start := time.Now()
		got, err := e.Heartbeat(ctx, who, h)
		cancel()
		t.Logf("applied=%d issued=%d latency=%s err=%v", version, issued.Version, time.Since(start), err)
		check(t, err)
		if got.Permit == nil || got.Version != issued.Version || !blocked() {
			t.Fatal("heartbeat did not return under the existing grant while sampling", got)
		}
	}
}
