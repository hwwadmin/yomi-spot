package integration

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 模拟控制事务暂时无法结束。各 Worker 都要上报进度，续租与提交查证
// 不依赖控制锁，必须能够借到同一个有限连接池中的连接。
func TestRecoveryRenewWhileControlWaitsFillPool(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	f.b2.DB.SetMaxOpenConns(4)
	for i := 1; i <= 6; i++ {
		f.submit(i)
	}
	a := f.allocation(1, 5, f.session("spot", protocol.Spot))
	f.install(a)
	src := f.source(f.b2, nil)
	xs := make([]task.Execution, 5)
	for i := range xs {
		got, err := src.Claim(f.ctx, request(a.Grants[0]))
		check(t, err)
		if got.Execution == nil {
			t.Fatal(got)
		}
		xs[i] = *got.Execution
	}
	key, err := json.Marshal(a.Queue)
	check(t, err)
	tx, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	var pid int
	check(t, tx.QueryRow("SELECT pg_backend_pid() FROM pg_advisory_xact_lock(1936715636,hashtext($1))", string(key)).Scan(&pid))
	unlock := sync.OnceValue(tx.Rollback)
	defer unlock()
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	wait := make(chan error, 4)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for _, x := range xs[:4] {
		wg.Go(func() { wait <- src.ReportProgress(ctx, x, task.Progress{Stage: "holding"}) })
	}
	// 三个共享锁确实阻塞时，第四个进度调用须在连接池外等待。
	for {
		var blocked int
		check(t, f.b.DB.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))", pid).Scan(&blocked))
		if blocked >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	probe, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	updated, d, err := src.Renew(probe, task.Renewal{Execution: xs[4], RequestID: "renew-under-pressure"})
	if err != nil || d != task.Applied || !updated.ExpiresAt.After(xs[4].ExpiresAt) {
		t.Fatalf("renewal starved: %v %v pool=%+v", d, err, f.b2.DB.Stats())
	}
	if decision, err := src.ResolveCommit(probe, xs[4].ID); err != nil || decision != task.NotApplied {
		t.Fatal("resolve blocked or wrong decision", decision, err)
	}
	check(t, unlock())
	for range 4 {
		check(t, <-wait)
	}
	wg.Wait()
	if s := f.b2.DB.Stats(); s.InUse != 0 || s.WaitCount != 0 {
		t.Fatal(s)
	}
}
