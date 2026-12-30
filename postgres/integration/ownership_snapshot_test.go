package integration

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 持有任务写锁时，归属检查仍须读取已提交快照。锁内的取消不能提前可见，
// 锁释放后必须读到新的取消状态。不同尝试、会话和凭据不得复用结果。
func TestOwnershipSnapshotUnderJobLock(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	id := f.submit(1).TaskID
	a := f.allocation(1, 1, f.session("resident", protocol.Resident), f.session("spot", protocol.Spot))
	f.install(a)
	src := f.source(f.b2, nil)
	claim, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if claim.Execution == nil {
		t.Fatal(claim)
	}
	x := *claim.Execution
	verify := func(v task.Execution, want task.Ownership) {
		t.Helper()
		ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
		defer cancel()
		got, err := src.CheckOwnership(ctx, v)
		if err != nil || got != want {
			t.Fatalf("ownership=%v want=%v err=%v", got, want, err)
		}
	}
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	held, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer held.Rollback()
	check(t, m.CancelTx(f.ctx, held, id, 1))
	verify(x, task.Held)
	bad := x
	bad.Token = []byte("invalid")
	verify(bad, task.Revoked)
	bad = x
	bad.ID.Session = a.Grants[1].Session
	verify(bad, task.Revoked)
	bad = x
	bad.ID.AttemptID = "missing"
	verify(bad, task.Revoked)
	bad = x
	bad.ID.TaskID = "other"
	verify(bad, task.Revoked)
	_, err = held.ExecContext(f.ctx, "UPDATE "+f.name+" SET eligible=false WHERE id=$1", id)
	check(t, err)
	check(t, held.Commit())
	verify(x, task.CancelRequested)
	d, err := src.Commit(f.ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
	check(t, err)
	if d != task.Lost {
		t.Fatal(d)
	}
	verify(x, task.Revoked)
}
