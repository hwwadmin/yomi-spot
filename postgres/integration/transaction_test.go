package integration

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/task/tasktest"
)

func TestCompetingClaims(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		sources := []pgqueue.TableSource{f.source(f.b, nil), f.source(f.b2, nil)}
		spots := []protocol.Session{f.session("s1", protocol.Spot), f.session("s2", protocol.Spot)}
		for i := range 2 {
			f.submit(i*2 + 1)
			a := f.allocation(uint64(i+1), 1, spots...)
			if i == 1 {
				f.submit(i*2 + 2)
				a = f.allocation(2, 1, spots[0])
			}

			f.install(a)
			type answer struct {
				result task.ClaimResult
				err    error
			}
			ch := make(chan answer, 2)
			gate := make(chan struct{})
			for k, src := range sources {
				req := request(a.Grants[k%len(a.Grants)])
				go func() { <-gate; r, err := src.Claim(ctx, req); ch <- answer{r, err} }()
			}
			close(gate)
			won := 0
			var x task.Execution
			for range 2 {
				res := <-ch
				check(t, res.err)
				switch res.result.Decision {
				case task.Applied:
					won++
					x = *res.result.Execution
				case task.NotApplied:
				default:
					t.Fatal(res.result)
				}
			}
			if won != 1 {
				t.Fatalf("race %d grants=%d", i, won)
			}
			tasktest.CommitReplay(t, ctx, sources[1], task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
		}
	})
}

func TestLeaseRecovery(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(2)
		a := f.allocation(1, 1, f.session("r", protocol.Resident))
		f.install(a)
		b := f.b
		b.LeaseDuration = 250 * time.Millisecond
		src := f.source(b, nil)
		x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
		renewal := task.Renewal{RequestID: "one", Execution: x}
		newer, d, err := src.Renew(ctx, renewal)
		check(t, err)
		if d != task.Applied || !newer.ExpiresAt.After(x.ExpiresAt) {
			t.Fatal(d)
		}
		again, d, err := src.Renew(ctx, renewal)
		check(t, err)
		if d != task.Applied || !newer.ExpiresAt.Equal(again.ExpiresAt) {
			t.Fatal("renew replay extended")
		}
		_, err = f.b2.DB.Exec("SELECT pg_sleep(0.27)")
		check(t, err)
		if d, err := src.Commit(ctx, task.Completion{Execution: newer, Outcome: task.Succeeded}); err != nil || d != task.Lost {
			t.Fatal(d, err)
		}
		report, err := f.q.Maintenance.Maintain(ctx, f.routing.Queue, 1)
		check(t, err)
		if report.Reclaimed != 1 {
			t.Fatal(report)
		}
		src = f.source(f.b2, nil)
		x = *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
		inv := task.Invalidation{NotificationID: "gone", Session: x.ID.Session}
		for range 2 {
			check(t, f.q.Recovery.Recover(ctx, inv))
		}
		if d, err := src.Release(ctx, x); err != nil || d != task.Lost {
			t.Fatal(d, err)
		}
		if got, err := src.Claim(ctx, request(a.Grants[0])); err != nil || got.Decision != task.NotApplied {
			t.Fatal("revived invalidated session", err)
		}
		next := f.allocation(2, 1, f.session("r2", protocol.Resident))
		f.install(next)
		x = *tasktest.ClaimReplay(t, ctx, src, request(next.Grants[0])).Execution
		for range 2 {
			if d, err := src.Release(ctx, x); err != nil || d != task.Applied {
				t.Fatal(d, err)
			}
		}
		x = *tasktest.ClaimReplay(t, ctx, src, request(next.Grants[0])).Execution
		tasktest.CommitReplay(t, ctx, src, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("4")})
		if f.p == nil {
			f.assertResult(2, 1, 0)
		} else {
			f.assertResult(2, 4, 0)
		}
	})
}

func TestSubmitTxAndCancellation(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	tx, err := f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	req := task.Request[int]{DedupKey: "order", Input: 6}
	ref, err := f.p.SubmitTx(ctx, tx, req)
	check(t, err)
	check(t, tx.Rollback())
	if _, err = f.p.Query(ctx, ref); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("rolled back submission remained", err)
	}
	tx, err = f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	ref, err = f.p.SubmitTx(ctx, tx, req)
	check(t, err)
	check(t, tx.Commit())
	again, err := f.p.Submit(ctx, req)
	check(t, err)
	if ref != again {
		t.Fatal("dedup lost")
	}
	req.Input++
	if _, err = f.p.Submit(ctx, req); !errors.Is(err, pgqueue.ErrConflict) {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer cancel()
	if _, err = f.p.Wait(wait, ref); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	status, err := f.p.Query(ctx, ref)
	check(t, err)
	if status.Phase != task.Pending {
		t.Fatal("Wait canceled work")
	}
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	src, err := pgqueue.OpenWorker(ctx, f.b2)
	check(t, err)
	x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
	check(t, src.ReportProgress(ctx, x, task.Progress{Completed: 1, Total: 2}))
	watch, stop := context.WithCancel(ctx)
	defer stop()
	ch, err := src.Watch(watch, x.ID.Session)
	check(t, err)
	result, err := f.p.Cancel(ctx, ref)
	check(t, err)
	if result != task.CancelAccepted {
		t.Fatal(result)
	}
	select {
	case event := <-ch:
		if event.Execution != x.ID || event.Reason != task.CancelRequested {
			t.Fatal(event)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("missing cancellation")
	}
	status, err = f.p.Query(ctx, ref)
	check(t, err)
	if status.Phase != task.CancelPending || status.Progress == nil || status.Progress.Completed != 1 {
		t.Fatal(status)
	}
	tasktest.CommitReplay(t, ctx, src, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("36")})
	status, err = f.p.Wait(ctx, ref)
	check(t, err)
	if status.Outcome != task.Canceled {
		t.Fatal(status)
	}
	ref, err = f.p.Submit(ctx, task.Request[int]{DedupKey: "future", AvailableAt: time.Now().Add(time.Hour)})
	check(t, err)
	_, err = f.p.Cancel(ctx, ref)
	check(t, err)
	status, err = f.p.Query(ctx, ref)
	check(t, err)
	if status.Outcome != task.Canceled || status.Attempts != 0 {
		t.Fatal(status)
	}
}

func TestTableRollbackAndVersion(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	f.submit(1)
	f.submit(2)
	_, err := f.b.DB.Exec("UPDATE " + f.name + " SET n=-1 WHERE n=1")
	check(t, err)
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	load, finish := f.mapping.Load, f.mapping.Finish
	changed := true
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		if changed {
			changed = false
			return 0, pgqueue.RowChanged, nil
		}
		return load(ctx, tx, r)
	}
	fail := false
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, res pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		w, err := finish(ctx, tx, r, res)
		if fail {
			return "", errors.New("rollback after update")
		}
		return w, err
	}
	src := f.source(f.b2, nil)
	r, err := src.Claim(ctx, request(a.Grants[0]))
	check(t, err)
	if r.Decision != task.NotApplied || r.Reason != task.CandidateFinalized {
		t.Fatal(r)
	}
	var bad int
	check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.name+" WHERE done AND cause='invalid_input' AND attempt='' AND failures=0").Scan(&bad))
	if bad != 1 {
		t.Fatal("bad row not finalized")
	}
	x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
	fail = true
	c := task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("4")}
	if d, err := src.Commit(ctx, c); err == nil || d == task.Applied {
		t.Fatal("committed failed callback")
	}
	id, ok, err := pgqueue.ActiveAttempt(ctx, f.b, f.refs[2])
	check(t, err)
	if !ok || id != x.ID.AttemptID {
		t.Fatal("execution lost")
	}
	fail = false
	res, err := f.b.DB.Exec("UPDATE " + f.name + " SET version=2 WHERE n=2 AND writes=0 AND NOT done")
	check(t, err)
	if n, _ := res.RowsAffected(); n != 1 {
		t.Fatal("business rollback failed")
	}
	if d, err := src.Commit(ctx, c); err != nil || d != task.Lost {
		t.Fatal(d, err)
	}
	newer := tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0]))
	if newer.Execution.ID == x.ID {
		t.Fatal("old version revived")
	}
	c.Execution = *newer.Execution
	tasktest.CommitReplay(t, ctx, src, c)
	f.assertResult(2, 1, 0)
}

func TestReadOnlyAndExpiration(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		var ref task.Reference
		if f.p == nil {
			ref = f.submit(9)
			_, err := f.b.DB.Exec("UPDATE " + f.name + " SET deadline=now()-interval '1 second',eligible=false")
			check(t, err)
			f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
				return pgqueue.CandidateQuery{SQL: "SELECT id task_id,version::text,deadline,eligible FROM " + f.name + " WHERE NOT done"}, nil
			}
			f.scheduler()
		} else {
			var err error
			ref, err = f.p.Submit(ctx, task.Request[int]{DedupKey: "expires", Input: 9, Deadline: time.Now().Add(250 * time.Millisecond)})
			check(t, err)
			_, err = f.b.DB.Exec("SELECT pg_sleep(0.30)")
			check(t, err)
		}
		d, err := f.q.Demand.Sample(ctx, task.SampleRequest{Queue: ref.Queue, SampleID: "read"})
		check(t, err)
		if len(d.Groups) != 0 {
			t.Fatal(d)
		}
		types, err := f.q.Compatibility.UnfinishedTypes(ctx, ref.Queue)
		check(t, err)
		if len(types) != 1 {
			t.Fatal("sampling wrote state")
		}
		for i := range 2 {
			report, err := f.q.Maintenance.Maintain(ctx, ref.Queue, 1)
			check(t, err)
			if report.Expired != 1-i {
				t.Fatal(report)
			}
		}
		if f.p != nil {
			status, err := f.p.Query(ctx, ref)
			check(t, err)
			if status.Cause != task.DeadlineExceeded || status.Attempts != 0 {
				t.Fatal(status)
			}
		} else {
			var count int
			check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.name+" WHERE done AND cause='deadline_exceeded' AND attempt='' AND writes=1").Scan(&count))
			if count != 1 {
				t.Fatal("expired task not finalized")
			}
		}
	})
}
