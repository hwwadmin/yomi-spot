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
)

func TestRestartBudgetAndExecutionFacts(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	id := f.submit(8).TaskID
	s := f.session("local", protocol.Resident)
	a := f.allocation(1, 1, s)
	a.RetryDelays = []time.Duration{time.Hour}
	f.install(a)
	finish := f.mapping.Finish
	var calls int
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		calls++
		x := out.Execution
		if out.AttemptID == "" || x == nil || x.Worker != s.Worker || x.Attempt != 1 || x.StartedAt.IsZero() || x.DecidedAt.Before(x.StartedAt) || r.Round != uint64(calls) {
			t.Fatalf("execution info %+v row %+v", x, r)
		}
		return finish(ctx, tx, r, out)
	}
	src := f.source(f.b2, nil)
	tx := func() *sql.Tx { v, err := f.b.DB.BeginTx(ctx, nil); check(t, err); return v }
	conflict := func(err error) {
		t.Helper()
		if !errors.Is(err, pgqueue.ErrConflict) {
			t.Fatal(err)
		}
	}
	v := tx()
	conflict(m.RetryTx(ctx, v, id, 1))
	check(t, m.RestartTx(ctx, v, id, 1))
	check(t, v.Rollback())
	before, err := m.Inspect(ctx, id)
	check(t, err)
	if before.Recorded {
		t.Fatal(before)
	}
	claim := func() task.Execution {
		x, err := src.Claim(ctx, request(a.Grants[0]))
		check(t, err)
		if x.Execution == nil || x.Execution.Attempt != 1 {
			t.Fatal(x)
		}
		return *x.Execution
	}
	submit := func(c task.Completion) {
		t.Helper()
		d, err := src.Commit(ctx, c)
		if err != nil || d != task.Applied {
			t.Fatal(d, err)
		}
	}
	first := claim()
	v = tx()
	conflict(m.RestartTx(ctx, v, id, 1))
	check(t, v.Rollback())
	old := task.Completion{Execution: first, Outcome: task.Retryable, ReasonCode: "busy"}
	submit(old)
	v = tx()
	conflict(m.RetryTx(ctx, v, id, 1))
	check(t, m.RestartTx(ctx, v, id, 1))
	_, err = v.Exec("UPDATE " + f.name + " SET failures=0")
	check(t, err)
	check(t, v.Rollback())
	st, err := m.Inspect(ctx, id)
	check(t, err)
	if st.Round != 1 || st.Attempts != 1 || st.FailureCount != 1 || st.RetryAt.IsZero() {
		t.Fatal(st)
	}
	v = tx()
	check(t, m.RestartTx(ctx, v, id, 1))
	_, err = v.Exec("UPDATE " + f.name + " SET failures=0")
	check(t, err)
	check(t, v.Commit())
	v = tx()
	conflict(m.RestartTx(ctx, v, id, 1))
	check(t, v.Rollback())
	st, err = m.Inspect(ctx, id)
	check(t, err)
	if st.Round != 2 || st.Attempts != 0 || st.FailureCount != 0 || !st.RetryAt.IsZero() {
		t.Fatal(st)
	}
	second := claim()
	submit(old) // 旧请求重放只能查原决定，不得改动新一轮。
	st, err = m.Inspect(ctx, id)
	check(t, err)
	if st.Active == nil || st.Active.ID != second.ID || st.FailureCount != 0 || calls != 1 {
		t.Fatal(st, calls)
	}
	submit(task.Completion{Execution: second, Outcome: task.Succeeded, Output: []byte("64")})
	v = tx()
	conflict(m.RestartTx(ctx, v, id, 2))
	check(t, v.Rollback())
	f.assertResult(8, 2, 0)
	h, err := m.History(ctx, id, 0, 5)
	check(t, err)
	if len(h) != 2 || h[0].Round != 2 || h[1].Round != 1 || calls != 2 {
		t.Fatal(h, calls)
	}
}

func TestUnclaimedFinishHasNoExecution(t *testing.T) {
	f := setup(t, true)
	f.submit(-1)
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	finish := f.mapping.Finish
	called := false
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		if out.Execution != nil || out.AttemptID != "" || out.Cause != task.InvalidInput {
			t.Fatal(out)
		}
		called = true
		return finish(ctx, tx, r, out)
	}
	x, err := f.source(f.b2, nil).Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if !called || x.Execution != nil {
		t.Fatal(x)
	}
}

// 管理员并发点击同一轮重开时只有一个事务获得新轮次。
func TestConcurrentRestartOnlyOneRound(t *testing.T) {
	f := setup(t, true)
	id := f.submit(5).TaskID
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	tx, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	check(t, m.AdoptTx(f.ctx, tx, id, pgqueue.PriorState{FailureCount: 8, RetryAt: time.Now().Add(time.Hour)}))
	check(t, tx.Commit())
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, db := range []*sql.DB{f.b.DB, f.b2.DB} {
		go func() {
			<-start
			tx, err := db.BeginTx(f.ctx, nil)
			if err == nil {
				if err = m.RestartTx(f.ctx, tx, id, 1); err != nil {
					_ = tx.Rollback()
				} else {
					err = tx.Commit()
				}
			}
			results <- err
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, pgqueue.ErrConflict) {
		t.Fatal(first, second)
	}
	st, err := m.Inspect(f.ctx, id)
	check(t, err)
	if st.Round != 2 || st.Attempts != 0 || st.FailureCount != 0 || !st.RetryAt.IsZero() {
		t.Fatal(st)
	}
}
