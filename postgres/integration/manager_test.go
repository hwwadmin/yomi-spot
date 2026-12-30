package integration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestTableManagement(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	mgr, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	ref := f.submit(3)
	s := f.session("r", protocol.Resident)
	a := f.allocation(1, 1, s)
	f.install(a)
	src := f.source(f.b2, nil)
	claim := func() task.Execution {
		r, err := src.Claim(ctx, request(a.Grants[0]))
		check(t, err)
		if r.Execution == nil {
			t.Fatal(r)
		}
		return *r.Execution
	}
	x := claim()
	check(t, src.ReportProgress(ctx, x, task.Progress{Completed: 2, Total: 3, Unit: "part"}))
	read := func() pgqueue.TableStatus { v, err := mgr.Inspect(ctx, ref.TaskID); check(t, err); return v }
	if v := read(); v.Active == nil || v.Active.ID != x.ID || v.Progress == nil || v.Progress.Completed != 2 || v.Round != 1 {
		t.Fatal(v)
	}
	tx, err := f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	check(t, mgr.CancelTx(ctx, tx, ref.TaskID, 1))
	check(t, tx.Rollback())
	if v := read(); v.CancelRequested {
		t.Fatal(v)
	}
	watch, stop := context.WithCancel(ctx)
	defer stop()
	rev, err := src.Watch(watch, s)
	check(t, err)
	tx, err = f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	check(t, mgr.CancelTx(ctx, tx, ref.TaskID, 1))
	_, err = tx.ExecContext(ctx, "UPDATE "+f.name+" SET done=true,version=version+1 WHERE id=$1", ref.TaskID)
	check(t, err)
	check(t, tx.Commit())
	select {
	case msg := <-rev:
		if msg.Execution != x.ID || msg.Reason != task.CancelRequested {
			t.Fatal(msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no revocation")
	}
	tx, err = f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	if err = mgr.RetryTx(ctx, tx, ref.TaskID, 1); !errors.Is(err, pgqueue.ErrConflict) {
		t.Fatal("restarted while running", err)
	}
	check(t, tx.Rollback())
	late := task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("81")}
	if d, err := src.Commit(ctx, late); err != nil || d != task.Lost {
		t.Fatal(d, err)
	}
	if v := read(); v.Outcome != task.Canceled || v.Active != nil {
		t.Fatal(v)
	}
	for _, rollback := range []bool{true, false} {
		tx, err = f.b.DB.BeginTx(ctx, nil)
		check(t, err)
		check(t, mgr.RetryTx(ctx, tx, ref.TaskID, 1))
		_, err = tx.ExecContext(ctx, "UPDATE "+f.name+" SET done=false,version=version+1 WHERE id=$1", ref.TaskID)
		check(t, err)
		if rollback {
			check(t, tx.Rollback())
			if read().Round != 1 {
				t.Fatal("retry leaked")
			}
		} else {
			check(t, tx.Commit())
		}
	}
	y := claim()
	tx, err = f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	if err = mgr.CancelTx(ctx, tx, ref.TaskID, 1); !errors.Is(err, pgqueue.ErrConflict) {
		t.Fatal("stale cancel", err)
	}
	check(t, tx.Rollback())
	if d, err := src.Commit(ctx, late); err != nil || d != task.Lost {
		t.Fatal(d, err)
	}
	if v := read(); v.Progress != nil || v.FailureCount != 0 || v.Round != 2 || v.Active == nil || v.Active.ID != y.ID || v.Attempts != 1 {
		t.Fatal(v)
	}
	d, err := src.Commit(ctx, task.Completion{Execution: y, Outcome: task.Succeeded, Output: []byte("9")})
	if d != task.Applied || err != nil {
		t.Fatal(d, err)
	}
	f.assertResult(3, 1, 0)
	first, err := mgr.History(ctx, ref.TaskID, 0, 1)
	check(t, err)
	if len(first) != 1 || first[0].Round != 2 || first[0].ID != y.ID || first[0].EndedAt.IsZero() {
		t.Fatal(first)
	}
	last, err := mgr.History(ctx, ref.TaskID, first[0].Sequence, 10)
	check(t, err)
	if len(last) != 1 || last[0].Round != 1 || last[0].ID != x.ID {
		t.Fatal(last)
	}
}

func TestTableNoDeadlineAndClaimPruning(t *testing.T) {
	f := setup(t, true)
	q, err := pgqueue.OpenTableScheduler(f.ctx, f.b, f.table)
	check(t, err)
	f.q = q
	a := f.allocation(1, 1, f.session("one", protocol.Resident))
	f.install(a)
	src := f.source(f.b, nil)
	for range 3 {
		r, err := src.Claim(f.ctx, request(a.Grants[0]))
		if err != nil || r.Decision != task.NotApplied {
			t.Fatal(r, err)
		}
	}
	schema := f.b.Schema
	_, err = f.b.DB.Exec("UPDATE " + schema + ".claims SET prune_after=now()-interval '1 hour'; INSERT INTO " + schema + ".claims(pool,session_id,request_id,data,prune_after) SELECT pool,session_id,i::text,data,prune_after FROM (SELECT * FROM " + schema + ".claims LIMIT 1)c CROSS JOIN generate_series(1,4100)i")
	check(t, err)
	original := request(a.Grants[0])
	lookup := task.ClaimRequest{Authority: task.Authority{Session: original.Session}, RequestID: original.RequestID, LookupOnly: true}
	_, err = src.Claim(f.ctx, lookup)
	check(t, err)
	report, err := q.Maintenance.Maintain(f.ctx, f.routing.Queue, 2)
	check(t, err)
	if report.PrunedClaims != 4096 {
		t.Fatal(report)
	}
	var n int
	check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.b.Schema+".claims").Scan(&n))
	if n != 8 {
		t.Fatal(n)
	}
	_, err = q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
	check(t, err)
	var until time.Time
	check(t, f.b.DB.QueryRow("SELECT count(*),min(prune_after) FROM "+schema+".claims").Scan(&n, &until))
	if n != 1 || until.Before(a.Grants[0].Allowance.ExpiresAt.Add(24*time.Hour-time.Millisecond)) {
		t.Fatal(n, until)
	}
	f.submit(1)
	late, err := src.Claim(f.ctx, original)
	check(t, err)
	if late.Decision != task.NotApplied || late.Execution != nil {
		t.Fatal(late)
	}
	table := f.table
	table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,now() AS deadline FROM " + f.name}, nil
	}
	q, err = pgqueue.OpenTableScheduler(f.ctx, f.b, table)
	check(t, err)
	if _, err = q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "x"}); err == nil {
		t.Fatal("deadline without finalizer")
	}
}

func TestWeightedCandidatesAndRetryOverride(t *testing.T) {
	f := setup(t, true)
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,n AS weight FROM " + f.name + " WHERE NOT done"}, nil
	}
	f.scheduler()
	f.submit(1)
	f.submit(5)
	d, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "cost"})
	check(t, err)
	if len(d.Groups) != 1 || d.Groups[0].Ready != 2 || d.Groups[0].ReadyWeight != 6 {
		t.Fatal(d)
	}
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	a.RetryByCode = map[string][]time.Duration{"permanent": {}}
	f.install(a)
	src := f.source(f.b, nil)
	r, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if r.Execution == nil {
		t.Fatal(r)
	}
	later := f.allocation(2, 1, a.Grants[0].Session)
	f.install(later)
	result, err := src.Commit(f.ctx, task.Completion{Execution: *r.Execution, Outcome: task.Retryable, ReasonCode: "permanent"})
	check(t, err)
	mgr, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	status, err := mgr.Inspect(f.ctx, r.Execution.ID.TaskID)
	check(t, err)
	if result != task.Applied || status.Outcome != task.Failed || status.FailureCount != 1 || !status.RetryAt.IsZero() {
		t.Fatal(result, status)
	}
}
