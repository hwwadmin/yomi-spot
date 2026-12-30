package txqueue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"
	"time"
)

// 在 database/sql 的后台回滚已经接管事务、驱动还没完成回滚时返回回调。
type delayedRollback struct {
	driver.Conn
	started, allow chan struct{}
}

func (d *delayedRollback) Driver() driver.Driver                        { return nil }
func (d *delayedRollback) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *delayedRollback) Close() error                                 { return nil }
func (d *delayedRollback) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return d, nil
}
func (d *delayedRollback) Commit() error { panic("unexpected commit") }
func (d *delayedRollback) Rollback() error {
	close(d.started)
	<-d.allow
	return nil
}

func TestCanceledTransactionWaitsForDriver(t *testing.T) {
	driver := &delayedRollback{started: make(chan struct{}), allow: make(chan struct{})}
	db := DB{Conn: sql.OpenDB(driver)}
	defer db.Conn.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := db.once(ctx, AllocateLane, func(ctx context.Context, tx *sql.Tx) error {
			cancel()
			<-driver.started
			return ctx.Err()
		})
		done <- err
	}()
	select {
	case <-driver.started:
	case err := <-done:
		t.Fatalf("transaction did not enter rollback: %v", err)
	case <-time.After(3 * time.Second):
		close(driver.allow)
		t.Fatal("rollback did not start")
	}
	select {
	case err := <-done:
		n := db.Conn.Stats().InUse
		close(driver.allow)
		t.Fatalf("returned before driver rollback: in use=%d err=%v", n, err)
	case <-time.After(40 * time.Millisecond):
	}
	close(driver.allow)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || db.Conn.Stats().InUse != 0 {
			t.Fatal(err, db.Conn.Stats())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("transaction did not finish after rollback")
	}
}
