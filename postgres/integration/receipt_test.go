package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/lib/pq"
)

// 只在真实 COMMIT 成功后丢掉回执。查证使用正常连接，避免把已提交的管理操作重放。
type lostConnector struct{ driver.Connector }
type lostConnection struct{ driver.Conn }
type lostTransaction struct{ driver.Tx }

func (c lostConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return lostConnection{conn}, nil
}
func (c lostConnection) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if err != nil {
		return nil, err
	}
	return lostTransaction{tx}, nil
}
func (tx lostTransaction) Commit() error {
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return errors.New("injected receipt loss")
}

func TestManagementUnknownCommitNotReplayed(t *testing.T) {
	f := setup(t, true)
	id := f.submit(9).TaskID
	connector, err := pq.NewConnector(os.Getenv("YOMI_SPOT_TEST_DSN"))
	check(t, err)
	b := f.b
	b.DB = sql.OpenDB(lostConnector{connector})
	defer b.DB.Close()
	m, err := pgqueue.OpenTableManager(f.ctx, b, f.routing.Queue)
	check(t, err)
	calls := 0
	update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		calls++
		return tx.ExecContext(ctx, "UPDATE "+f.name+" SET writes=writes+1 WHERE id=$1", id)
	}
	round, err := m.WithRequest("restart-1", "version1").Restart(f.ctx, id, 1, update)
	if !errors.Is(err, pgqueue.ErrCommitUnknown) || calls != 1 || round != 0 {
		t.Fatal(round, calls, err)
	}
	fresh, err := pgqueue.OpenTableManager(f.ctx, f.b2, f.routing.Queue)
	check(t, err)
	receipt, ok, err := fresh.Receipt(f.ctx, "restart-1")
	if err != nil || !ok || receipt.Operation != "restart" || receipt.TaskID != id || receipt.ExpectedRound != 1 || receipt.Round != 2 {
		t.Fatal(receipt, ok, err)
	}
	round, err = fresh.WithRequest("restart-1", "version1").Restart(f.ctx, id, 1, update)
	if err != nil || round != 2 || calls != 1 {
		t.Fatal(round, err, calls)
	}
	status, err := fresh.Inspect(f.ctx, id)
	check(t, err)
	var writes int
	check(t, f.b.DB.QueryRow("SELECT writes FROM "+f.name+" WHERE id=$1", id).Scan(&writes))
	if writes != 1 || status.Round != 2 {
		t.Fatal(status, writes)
	}
}

func TestReceiptConcurrentAndRollback(t *testing.T) {
	f := setup(t, true)
	id := f.submit(7).TaskID
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	m2, err := pgqueue.OpenTableManager(f.ctx, f.b2, f.routing.Queue)
	check(t, err)
	update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		return tx.ExecContext(ctx, "UPDATE "+f.name+" SET writes=writes+1 WHERE id=$1", id)
	}
	at := time.Now().UTC().Add(time.Minute)
	errs := make(chan error, 2)
	for _, mgr := range []*pgqueue.TableManager{m, m2} {
		go func() { _, err := mgr.WithRequest("key", "a").Reschedule(f.ctx, id, 1, at, update); errs <- err }()
	}
	check(t, <-errs)
	check(t, <-errs)
	for _, v := range []struct {
		p     string
		when  time.Time
		round uint64
	}{{"b", at, 1}, {"a", at.Add(time.Second), 1}, {"a", at, 2}} {
		if _, err = m.WithRequest("key", v.p).Reschedule(f.ctx, id, v.round, v.when, update); !errors.Is(err, pgqueue.ErrConflict) {
			t.Fatal(err)
		}
	}
	_, err = m.WithRequest("zero", "a").Restart(f.ctx, id, 1, func(context.Context, *sql.Tx) (sql.Result, error) { return pgqueue.Affected(0, nil) })
	if !errors.Is(err, pgqueue.ErrConflict) {
		t.Fatal(err)
	}
	if _, ok, err := m2.Receipt(f.ctx, "zero"); ok || err != nil {
		t.Fatal(ok, err)
	}
	var w int
	check(t, f.b.DB.QueryRow("SELECT writes FROM "+f.name+" WHERE id=$1", id).Scan(&w))
	st, err := m2.Inspect(f.ctx, id)
	check(t, err)
	if w != 1 || st.Round != 1 {
		t.Fatal(w, st)
	}
}

// 模拟只丢写事务回执，读连接正常，可以在原调用中确认结果。
type dropWriteConnector struct{ driver.Connector }
type dropWriteConnection struct{ driver.Conn }

func (c dropWriteConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return dropWriteConnection{conn}, nil
}
func (c dropWriteConnection) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if err != nil || o.ReadOnly {
		return tx, err
	}
	return lostTransaction{tx}, nil
}

func TestManagementConfirmsExactRequest(t *testing.T) {
	f := setup(t, true)
	id := f.submit(3).TaskID
	connector, err := pq.NewConnector(os.Getenv("YOMI_SPOT_TEST_DSN"))
	check(t, err)
	b := f.b
	b.DB = sql.OpenDB(dropWriteConnector{connector})
	defer b.DB.Close()
	m, err := pgqueue.OpenTableManager(f.ctx, b, f.routing.Queue)
	check(t, err)
	calls := 0
	update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		calls++
		return tx.ExecContext(ctx, "UPDATE "+f.name+" SET writes=writes+1 WHERE id=$1", id)
	}
	for range 2 {
		n, err := m.WithRequest("same", "v1").Restart(f.ctx, id, 1, update)
		if err != nil || n != 2 || calls != 1 {
			t.Fatal(n, calls, err)
		}
	}
	if _, err = m.WithRequest("same", "v2").Restart(f.ctx, id, 1, update); !errors.Is(err, pgqueue.ErrConflict) || calls != 1 {
		t.Fatal(calls, err)
	}
	if _, err = m.Restart(f.ctx, id, 2, update); !errors.Is(err, pgqueue.ErrCommitUnknown) {
		t.Fatal("unidentified write cannot be confirmed", err)
	}
}

func TestAdoptBatchAtomic(t *testing.T) {
	f := setup(t, true)
	m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
	check(t, err)
	a, b := f.submit(1).TaskID, f.submit(2).TaskID
	rows := []pgqueue.Adoption{{TaskID: a, Prior: pgqueue.PriorState{FailureCount: 1}}, {TaskID: b, Prior: pgqueue.PriorState{FailureCount: 2}}}
	run := func(in []pgqueue.Adoption) error {
		tx, err := f.b.DB.BeginTx(f.ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err = m.AdoptBatchTx(f.ctx, tx, in); err != nil {
			return err
		}
		return tx.Commit()
	}
	check(t, run(rows[1:]))
	bad := append([]pgqueue.Adoption{}, rows...)
	bad[1].Prior.FailureCount++
	if err = run(bad); !errors.Is(err, pgqueue.ErrConflict) {
		t.Fatal(err)
	}
	if v, err := m.Inspect(f.ctx, a); err != nil || v.Recorded {
		t.Fatal("partial import", v, err)
	}
	if err = run([]pgqueue.Adoption{rows[0], rows[0]}); err == nil {
		t.Fatal("duplicate")
	}
	check(t, run(rows))
	check(t, run(rows))
	found, err := m.InspectMany(f.ctx, []string{a, b})
	check(t, err)
	if found[a].FailureCount != 1 || found[b].FailureCount != 2 || found[a].Attempts != 0 || found[b].Attempts != 0 {
		t.Fatal(found)
	}
}
