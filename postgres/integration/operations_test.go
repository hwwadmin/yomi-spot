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

func TestAdoptRescheduleAndInspectPage(t *testing.T) {
	f := setup(t, true)
	ctx := f.ctx
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	old, delayed := f.submit(1).TaskID, f.submit(2).TaskID
	past := pgqueue.PriorState{Outcome: task.Failed, FailureCount: 3}
	prior := pgqueue.PriorState{FailureCount: 1, RetryAt: time.Now().Add(time.Hour)}
	for _, rollback := range []bool{true, false} {
		tx, err := f.b.DB.BeginTx(ctx, nil)
		check(t, err)
		check(t, m.AdoptTx(ctx, tx, old, past))
		check(t, m.AdoptTx(ctx, tx, old, past))
		check(t, m.AdoptTx(ctx, tx, delayed, prior))
		if rollback {
			check(t, tx.Rollback())
		} else {
			check(t, tx.Commit())
		}
		v, err := m.Inspect(ctx, old)
		check(t, err)
		if v.Recorded == rollback {
			t.Fatal(v)
		}
	}
	a := f.allocation(1, 2, f.session("r", protocol.Resident))
	f.install(a)
	src := f.source(f.b2, nil)
	claim := func() *task.Execution {
		r, err := src.Claim(ctx, request(a.Grants[0]))
		check(t, err)
		return r.Execution
	}
	if claim() != nil {
		t.Fatal("adopted work leaked")
	}
	tx, err := f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	if !errors.Is(m.AdoptTx(ctx, tx, old, prior), pgqueue.ErrConflict) || !errors.Is(m.RescheduleTx(ctx, tx, old, 1, time.Time{}), pgqueue.ErrConflict) {
		t.Fatal("replaced terminal")
	}
	check(t, m.RetryTx(ctx, tx, old, 1))
	if !errors.Is(m.RescheduleTx(ctx, tx, old, 1, time.Time{}), pgqueue.ErrConflict) {
		t.Fatal("stale round")
	}
	check(t, m.RescheduleTx(ctx, tx, delayed, 1, time.Time{}))
	check(t, tx.Commit())
	x, y := claim(), claim()
	if x == nil || y == nil || x.ID.TaskID != old || y.ID.TaskID != delayed {
		t.Fatal(x, y)
	}
	page, err := m.InspectMany(ctx, []string{old, delayed, "unknown", old})
	check(t, err)
	if len(page) != 3 || page["unknown"].Recorded || page["unknown"].Round != 1 || page[old].Round != 2 || page[old].FailureCount != 0 || page[delayed].FailureCount != 1 || page[delayed].Active == nil || page[delayed].Active.ID != y.ID {
		t.Fatal(page)
	}
	running, err := m.Running(ctx, 0, 1)
	check(t, err)
	if len(running) != 1 || running[0].ID != y.ID {
		t.Fatal(running)
	}
	running, err = m.Running(ctx, running[0].Sequence, 2)
	check(t, err)
	if len(running) != 1 || running[0].ID != x.ID {
		t.Fatal(running)
	}
	tx, err = f.b.DB.BeginTx(ctx, nil)
	check(t, err)
	if !errors.Is(m.RescheduleTx(ctx, tx, old, 2, time.Time{}), pgqueue.ErrConflict) {
		t.Fatal("changed running task")
	}
	check(t, m.CancelTx(ctx, tx, old, 2))
	check(t, tx.Commit())
	short, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancel()
	if err := m.WaitCanceled(short, old, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("premature cancel %v", err)
	}
	if _, err = src.Release(ctx, *x); err != nil {
		t.Fatal(err)
	}
	check(t, m.WaitCanceled(ctx, old, 2))
	if !errors.Is(m.WaitCanceled(ctx, old, 1), pgqueue.ErrConflict) {
		t.Fatal("stale waiter")
	}
	if d, err := src.Commit(ctx, task.Completion{Execution: *y, Outcome: task.Retryable, ReasonCode: "transient"}); d != task.Applied || err != nil {
		t.Fatal(d, err)
	}
	v, err := m.Inspect(ctx, delayed)
	check(t, err)
	if v.FailureCount != 2 || v.RetryAt.IsZero() {
		t.Fatal(v)
	}
	running, err = m.Running(ctx, 0, 10)
	check(t, err)
	if len(running) != 0 {
		t.Fatal(running)
	}
}
