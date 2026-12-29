package integration

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestManagedChangesAtomic(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	id := f.submit(1).TaskID
	f.submit(2)
	update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		return tx.ExecContext(ctx, "UPDATE "+f.name+" SET writes=writes+1 WHERE id=$1", id)
	}
	injected := errors.New("second table failed")
	for _, mode := range []string{"missing", "multiple", "error", "nil"} {
		n, err := m.Restart(ctx, id, 1, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
			if _, err := update(ctx, tx); err != nil {
				return nil, err
			}
			switch mode {
			case "missing":
				return tx.ExecContext(ctx, "UPDATE "+f.name+" SET version=2 WHERE id='missing'")
			case "multiple":
				return tx.ExecContext(ctx, "UPDATE "+f.name+" SET version=2")
			case "nil":
				return nil, nil
			default:
				return nil, injected
			}
		})
		if n != 0 || err == nil || mode == "error" && !errors.Is(err, injected) {
			t.Fatal(mode, n, err)
		}
		if mode == "missing" || mode == "multiple" {
			var c *pgqueue.ManagementConflict
			if !errors.As(err, &c) || c.Reason != "row_mismatch" || !errors.Is(err, pgqueue.ErrConflict) {
				t.Fatal(err)
			}
		}
		v, err := m.Inspect(ctx, id)
		check(t, err)
		var changed int
		check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.name+" WHERE writes>0 OR version<>1").Scan(&changed))
		if v.Recorded || changed != 0 {
			t.Fatal("partial write", v, changed)
		}
	}
	// 首次回调已写入，强制一个 SQLSTATE 40001 验证整笔事务重试。
	calls := 0
	n, err := m.Adopt(ctx, id, pgqueue.PriorState{FailureCount: 2, RetryAt: time.Now().Add(time.Hour)}, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		calls++
		r, err := update(ctx, tx)
		if err == nil && calls == 1 {
			_, err = tx.ExecContext(ctx, "DO $$ BEGIN RAISE EXCEPTION 'retry' USING ERRCODE='40001'; END $$")
		}
		return r, err
	})
	check(t, err)
	if n != 1 || calls != 2 {
		t.Fatal(n, calls)
	}
	n, err = m.Reschedule(ctx, id, 1, time.Time{}, update)
	check(t, err)
	v, err := m.Inspect(ctx, id)
	check(t, err)
	if n != 1 || v.FailureCount != 2 || !v.RetryAt.IsZero() {
		t.Fatal(v)
	}
	n, err = m.Cancel(ctx, id, 1, update)
	check(t, err)
	if n != 1 {
		t.Fatal(n)
	}
	n, err = m.Retry(ctx, id, 1, update)
	check(t, err)
	if n != 2 {
		t.Fatal(n)
	}
	var writes int
	check(t, f.b.DB.QueryRow("SELECT writes FROM "+f.name+" WHERE id=$1", id).Scan(&writes))
	if writes != 4 {
		t.Fatal("callback writes", writes)
	}
}

func TestManagedRestartAndCompletionRace(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	a := f.allocation(1, 1, f.session("worker", protocol.Resident))
	f.install(a)
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	other, err := pgqueue.OpenTableManager(ctx, f.b2, f.routing.Queue)
	check(t, err)
	src := f.source(f.b2, nil)
	for i := range 6 {
		id := f.submit(i).TaskID
		var count atomic.Int32
		update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
			count.Add(1)
			return tx.ExecContext(ctx, "UPDATE "+f.name+" SET version=version+1 WHERE id=$1 AND NOT done", id)
		}
		result := make(chan error, 2)
		for _, mgr := range []*pgqueue.TableManager{m, other} {
			go func() {
				n, err := mgr.Restart(ctx, id, 1, update)
				if err == nil && n != 2 {
					err = errors.New("wrong round")
				}
				result <- err
			}()
		}
		e1, e2 := <-result, <-result
		if e1 != nil {
			e1, e2 = e2, e1
		}
		if e1 != nil || !errors.Is(e2, pgqueue.ErrConflict) || count.Load() != 1 {
			t.Fatal(e1, e2, count.Load())
		}
		got, err := src.Claim(ctx, request(a.Grants[0]))
		check(t, err)
		if got.Execution == nil || got.Execution.ID.TaskID != id {
			t.Fatal("missing claim")
		}
		if _, err = m.Restart(ctx, id, 2, update); !errors.Is(err, pgqueue.ErrConflict) || count.Load() != 1 {
			t.Fatal(err)
		}
		go func() {
			_, err := m.Cancel(ctx, id, 2, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
				return tx.ExecContext(ctx, "UPDATE "+f.name+" SET done=true,cause='cancel',writes=writes+1 WHERE id=$1 AND NOT done", id)
			})
			result <- err
		}()
		d, err := src.Commit(ctx, task.Completion{Execution: *got.Execution, Outcome: task.Succeeded, Output: []byte("1")})
		cancelErr := <-result
		check(t, err)
		v, err := m.Inspect(ctx, id)
		check(t, err)
		var cause string
		var writes int
		check(t, f.b.DB.QueryRow("SELECT cause,writes FROM "+f.name+" WHERE id=$1 AND done", id).Scan(&cause, &writes))
		if v.Active != nil || v.Round != 2 || writes != 1 {
			t.Fatal(v, writes)
		}
		switch d {
		case task.Applied:
			if !errors.Is(cancelErr, pgqueue.ErrConflict) || v.Outcome != task.Succeeded || cause == "cancel" {
				t.Fatal(cancelErr, v, cause)
			}
		case task.Lost:
			if cancelErr != nil || v.Outcome != task.Canceled || cause != "cancel" {
				t.Fatal(cancelErr, v, cause)
			}
		default:
			t.Fatal(d)
		}
	}
}

func TestAttemptHistoryAfterSuccess(t *testing.T) {
	f := setup(t, true)
	id := f.submit(7).TaskID
	a := f.allocation(1, 1, f.session("worker", protocol.Resident))
	f.install(a)
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	src := f.source(f.b2, nil)
	for _, code := range []string{"busy", "unavailable", ""} {
		got, err := src.Claim(f.ctx, request(a.Grants[0]))
		check(t, err)
		if got.Execution == nil {
			t.Fatal("missing attempt")
		}
		c := task.Completion{Execution: *got.Execution, Outcome: task.Retryable, ReasonCode: code}
		if code == "" {
			c.Outcome = task.Succeeded
			c.Output = []byte("49")
		}
		d, err := src.Commit(f.ctx, c)
		check(t, err)
		if d != task.Applied {
			t.Fatal(d)
		}
		if code != "" {
			_, err = m.Reschedule(f.ctx, id, 1, time.Time{}, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
				return tx.ExecContext(ctx, "UPDATE "+f.name+" SET eligible=true WHERE id=$1", id)
			})
			check(t, err)
		}
	}
	h, err := m.History(f.ctx, id, 0, 10)
	check(t, err)
	if len(h) != 3 || h[0].ReasonCode != "" || h[0].Outcome != task.Succeeded || h[1].ReasonCode != "unavailable" || h[2].ReasonCode != "busy" || h[2].FailureCount != 1 || h[1].FailureCount != 2 || h[0].FailureCount != 2 || !h[0].RetryAt.IsZero() || h[1].RetryAt.IsZero() || h[2].Duration() <= 0 {
		t.Fatal(h)
	}
}
