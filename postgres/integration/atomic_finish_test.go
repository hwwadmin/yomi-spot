package integration

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 在两个业务表都写入后才发现版本冲突，SDK 仍须提交原尝试的裁决。
func TestFinishSavepoint(t *testing.T) {
	for _, decision := range []pgqueue.WriteResult{pgqueue.Superseded, pgqueue.AlreadyDone, pgqueue.RowCanceled, pgqueue.Written} {
		t.Run(string(decision), func(t *testing.T) {
			f := setup(t, true)
			id := f.submit(7).TaskID
			ctx := f.ctx
			_, err := f.b.DB.Exec("CREATE TABLE " + f.name + "_output(id text primary key)")
			check(t, err)
			a := f.allocation(1, 1, f.session("r", protocol.Resident))
			f.install(a)
			calls := 0
			finish := f.mapping.Finish
			f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
				calls++
				if _, err := tx.ExecContext(ctx, "INSERT INTO "+f.name+"_output VALUES($1)", r.TaskID); err != nil {
					return "", err
				}
				_, err := finish(ctx, tx, r, out)
				return decision, err
			}
			src := f.source(f.b2, nil)
			got, err := src.Claim(ctx, request(a.Grants[0]))
			check(t, err)
			c := task.Completion{Execution: *got.Execution, Outcome: task.Succeeded, Output: []byte("49")}
			want := task.Lost
			writes := 0
			if decision == pgqueue.Written {
				want = task.Applied
				writes = 1
			}
			for range 2 {
				d, err := src.Commit(ctx, c)
				check(t, err)
				if d != want {
					t.Fatal(d)
				}
			}
			d, err := src.ResolveCommit(ctx, got.Execution.ID)
			check(t, err)
			if d != want || calls != 1 {
				t.Fatal(d, calls)
			}
			var changes, outputs int
			check(t, f.b.DB.QueryRow("SELECT writes,(SELECT count(*) FROM "+f.name+"_output) FROM "+f.name).Scan(&changes, &outputs))
			if changes != writes || outputs != writes {
				t.Fatal(changes, outputs)
			}
			m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
			check(t, err)
			s, err := m.Inspect(ctx, id)
			check(t, err)
			expected := map[pgqueue.WriteResult]task.Outcome{pgqueue.AlreadyDone: task.Succeeded, pgqueue.RowCanceled: task.Canceled, pgqueue.Written: task.Succeeded}
			if s.Outcome != expected[decision] || s.Active != nil || s.Attempts != 1 {
				t.Fatal(s)
			}
		})
	}
}

func TestUnclaimedSavepoint(t *testing.T) {
	f := setup(t, true)
	f.submit(-1)
	f.submit(2)
	f.submit(3)
	_, err := f.b.DB.Exec("UPDATE " + f.name + " SET deadline=now()-interval '1 minute' WHERE n>0")
	check(t, err)
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id task_id,version::text,deadline FROM " + f.name + " WHERE NOT done"}, nil
	}
	finish := f.mapping.Finish
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		_, err := finish(ctx, tx, r, out)
		if r.TaskID == f.refs[3].TaskID {
			return pgqueue.Written, err
		}
		return pgqueue.RowCanceled, err
	}
	f.scheduler()
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	x, err := f.source(f.b2, nil).Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if x.Execution != nil || x.Reason != task.CandidateFinalized {
		t.Fatal(x)
	}
	report, err := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 5)
	check(t, err)
	var writes, canceled int
	check(t, f.b.DB.QueryRow("SELECT sum(writes),(SELECT count(*) FROM "+f.b.Schema+".task_runtime WHERE status='canceled') FROM "+f.name).Scan(&writes, &canceled))
	if report.Expired != 1 || writes != 1 || canceled != 2 {
		t.Fatal(report, writes, canceled)
	}
}

func TestExpiredRuntimeAndInitialRestart(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	id := f.submit(9).TaskID
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	tx, err := f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	check(t, m.RestartTx(ctx, tx, id, 1))
	_, err = tx.ExecContext(ctx, "UPDATE "+f.name+" SET failures=0 WHERE id=$1 AND NOT done", id)
	check(t, err)
	check(t, tx.Commit())
	conflict := func(round uint64, reason string) {
		t.Helper()
		tx, err := f.b.DB.BeginTx(ctx, nil)
		check(t, err)
		defer tx.Rollback()
		err = m.RestartTx(ctx, tx, id, round)
		var c *pgqueue.ManagementConflict
		if !errors.Is(err, pgqueue.ErrConflict) || !errors.As(err, &c) || c.Round != 2 || c.Reason != reason {
			t.Fatal(err)
		}
	}
	conflict(1, "stale_round")
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	src := f.source(f.b2, nil)
	x, err := src.Claim(ctx, request(a.Grants[0]))
	check(t, err)
	check(t, src.ReportProgress(ctx, *x.Execution, task.Progress{Stage: "work"}))
	validate := func(status string, active bool) {
		t.Helper()
		s, err := m.Inspect(ctx, id)
		check(t, err)
		list, err := m.Running(ctx, 0, 5)
		check(t, err)
		var got string
		var details bool
		check(t, f.b.DB.QueryRow("SELECT status, worker_id IS NOT NULL OR stage IS NOT NULL OR attempt_id IS NOT NULL FROM "+f.b.Schema+".task_runtime WHERE task_id=$1", id).Scan(&got, &details))
		if s.Status != status || got != status || details != active || (s.Active != nil) != active || (len(list) > 0) != active || s.Round != 2 {
			t.Fatal(s, got, details, list)
		}
	}
	validate("running", true)
	_, err = f.b.DB.Exec("UPDATE " + f.b.Schema + `.attempts SET data=jsonb_set(data,'{Execution,ExpiresAt}',to_jsonb(now()-interval '1 minute')) WHERE active`)
	check(t, err)
	validate("reclaim_pending", false)
	conflict(2, "active")
	report, err := f.q.Maintenance.Maintain(ctx, f.routing.Queue, 2)
	check(t, err)
	if report.Reclaimed != 1 {
		t.Fatal(report)
	}
	validate("pending", false)
}
