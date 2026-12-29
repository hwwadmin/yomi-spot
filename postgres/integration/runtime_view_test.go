package integration

import (
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestRuntimeView(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx, db := f.t, f.ctx, f.b.DB
		ref := f.submit(1)
		f.submit(2)
		f.submit(3)
		s := f.session("base", protocol.Resident)
		a := f.allocation(1, 2, s)
		a.RetryDelays = []time.Duration{time.Hour}
		f.install(a)
		src := f.source(f.b2, nil)
		claim := func() task.Execution {
			r, err := src.Claim(ctx, request(a.Grants[0]))
			check(t, err)
			if r.Execution == nil || r.Execution.Attempt != 1 {
				t.Fatal(r)
			}
			return *r.Execution
		}
		x, y := claim(), claim()
		if err := src.ReportProgress(ctx, x, task.Progress{Stage: strings.Repeat("a", 65)}); err == nil {
			t.Fatal("unbounded stage")
		}
		check(t, src.ReportProgress(ctx, x, task.Progress{Stage: "write", Completed: 4, Total: 7, Unit: "rows"}))
		view := f.b.Schema + ".task_runtime"
		query := " FROM " + view + " WHERE queue_scope=$1 AND namespace=$2 AND pool_name=$3 AND task_id=$4"
		var count int
		args := []any{ref.Queue.Scope, pool.Namespace, pool.Name, x.ID.TaskID}
		check(t, db.QueryRow("SELECT count(*)"+query+" AND status='running' AND worker_id='base' AND worker_source='resident' AND started_at IS NOT NULL AND stage='write' AND completed=4 AND total=7 AND unit='rows' AND retry_at IS NULL AND round=1 AND attempts=1", args...).Scan(&count))
		if count != 1 {
			t.Fatal("missing active row")
		}
		if f.p == nil {
			// 未曾领取的业务行保留。先按运行状态筛选，再分页和计数。
			var id string
			check(t, db.QueryRow("SELECT o.id,count(*) OVER() FROM "+f.name+" o LEFT JOIN "+view+" r ON r.task_id=o.id AND r.queue_scope=$1 AND r.namespace=$2 AND r.pool_name=$3 WHERE NOT o.done AND r.status='running' ORDER BY o.id LIMIT 1 OFFSET 1", args[:3]...).Scan(&id, &count))
			if count != 2 || id != y.ID.TaskID {
				t.Fatal(id, count)
			}
			check(t, db.QueryRow("SELECT count(*) FROM "+f.name+" o LEFT JOIN "+view+" r ON r.task_id=o.id WHERE r.task_id IS NULL").Scan(&count))
			if count != 1 {
				t.Fatal("unexpected unclaimed rows", count)
			}
		}
		if _, err := db.Exec("UPDATE " + view + " SET task_id='change'"); err == nil {
			t.Fatal("writable view")
		}
		check(t, db.QueryRow("SELECT count(*) FROM information_schema.columns WHERE table_schema=$1 AND table_name='task_runtime' AND column_name IN ('token','data','input','output','session_id')", f.b.Schema).Scan(&count))
		if count != 0 {
			t.Fatal("internal columns exposed")
		}
		d, err := src.Commit(ctx, task.Completion{Execution: x, Outcome: task.Retryable, ReasonCode: "busy"})
		check(t, err)
		if d != task.Applied {
			t.Fatal(d)
		}
		check(t, db.QueryRow("SELECT count(*)"+query+" AND status='backoff' AND failure_count=1 AND retry_at>now() AND worker_id IS NULL AND stage IS NULL", args...).Scan(&count))
		if count != 1 {
			t.Fatal("stale progress after retry")
		}
		d, err = src.Commit(ctx, task.Completion{Execution: y, Outcome: task.Succeeded, Output: []byte("4")})
		check(t, err)
		args[3] = y.ID.TaskID
		check(t, db.QueryRow("SELECT count(*)"+query+" AND status='succeeded' AND attempt_id IS NULL", args...).Scan(&count))
		if count != 1 || d != task.Applied {
			t.Fatal("missing completion")
		}
	})
}

func TestRuntimeViewScopedAdoption(t *testing.T) {
	f := setup(t, true)
	id := f.submit(1).TaskID
	for _, name := range []string{"first", "second"} {
		q := f.routing.Queue
		q.Pool.Name = name
		m, err := pgqueue.OpenTableManager(f.ctx, f.b, q)
		check(t, err)
		tx, err := f.b.DB.Begin()
		check(t, err)
		check(t, m.AdoptTx(f.ctx, tx, id, pgqueue.PriorState{Outcome: task.Failed}))
		check(t, tx.Commit())
	}
	var n int
	check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.b.Schema+".task_runtime WHERE pool_name='first' AND task_id=$1 AND status='failed'", id).Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}
