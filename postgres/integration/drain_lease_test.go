package integration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
	"github.com/lib/pq"
)

func runFaultResident(t *testing.T, f *fixture, src tableworker.Source) (context.CancelFunc, <-chan struct{}) {
	t.Helper()
	e, _ := f.runController("worker-fault")
	_, err := e.ApplyPool(f.ctx, engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{
		{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 1}},
	}}, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		err := worker.New().Run(ctx, worker.Bindings{
			Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "r", Timing: worker.Timing{HeartbeatInterval: 50 * time.Millisecond, RenewBefore: 750 * time.Millisecond}},
			Tasks:  src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local"}},
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	t.Cleanup(func() { cancel(); awaitFault(t, done) })
	return cancel, done
}

func awaitFault(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(8 * time.Second):
		t.Fatal("fault synchronization timed out")
	}
}

// 模拟撤销轮询正在借用数据库连接时停机。收到取消后，驱动仍在清理。
type slowWatchConnector struct {
	driver.Connector
	armed                     atomic.Bool
	entered, canceled, resume chan struct{}
}
type slowWatchConn struct {
	driver.Conn
	owner *slowWatchConnector
}

func (s *slowWatchConnector) Connect(ctx context.Context) (driver.Conn, error) {
	c, err := s.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &slowWatchConn{c, s}, nil
}
func (c *slowWatchConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	s := c.owner
	if opts.ReadOnly && s.armed.CompareAndSwap(true, false) {
		close(s.entered)
		<-ctx.Done()
		close(s.canceled)
		<-s.resume
		return nil, ctx.Err()
	}
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}

func TestDrainJoinsPostgresWatch(t *testing.T) {
	f := setup(t, true)
	pg, err := pq.NewConnector(os.Getenv("YOMI_SPOT_TEST_DSN"))
	check(t, err)
	s := &slowWatchConnector{Connector: pg, entered: make(chan struct{}), canceled: make(chan struct{}), resume: make(chan struct{})}
	b := f.b2
	b.DB = sql.OpenDB(s)
	t.Cleanup(func() { b.DB.Close() })
	src := f.source(b, nil).(tableworker.Source)
	s.armed.Store(true)
	stop, done := runFaultResident(t, f, src)
	resume := sync.OnceFunc(func() { close(s.resume) })
	defer resume()
	awaitFault(t, s.entered)
	stop()
	awaitFault(t, s.canceled)
	select {
	case <-done:
		t.Errorf("Run returned before watch cleanup: connections in use=%d", b.DB.Stats().InUse)
	case <-time.After(200 * time.Millisecond):
	}
	resume()
	awaitFault(t, done)
	if n := b.DB.Stats().InUse; n != 0 {
		t.Fatalf("connections in use after drain: %d", n)
	}
}

type blockedCommitSource struct {
	tableworker.Source
	commits, resolves, renewals atomic.Int32
	first, renewed, applied     chan struct{}
}

func (s *blockedCommitSource) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	if s.commits.Add(1) == 1 {
		close(s.first)
	}
	d, err := s.Source.Commit(ctx, c)
	if d == task.Applied {
		close(s.applied)
	}
	return d, err
}
func (s *blockedCommitSource) ResolveCommit(ctx context.Context, id task.ExecutionID) (task.Decision, error) {
	d, err := s.Source.ResolveCommit(ctx, id)
	if d == task.NotApplied {
		s.resolves.Add(1)
	}
	return d, err
}
func (s *blockedCommitSource) Renew(ctx context.Context, r task.Renewal) (task.Execution, task.Decision, error) {
	x, d, err := s.Source.Renew(ctx, r)
	if d == task.Applied && s.resolves.Load() > 0 && s.renewals.Add(1) == 1 {
		close(s.renewed)
	}
	return x, d, err
}

// 控制行的排他锁只挡提交，不挡同一执行的查证和续租。先确认未提交，
// 再续租，最后放行写回。旧实现会一直等到原租约过期。
func TestCommitSurvivesBlockedControl(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.table.SingleRowFinish = true
	f.scheduler()
	f.submit(1)
	b := f.b2
	b.LeaseDuration = 1500 * time.Millisecond
	handler, allow := make(chan struct{}), make(chan struct{})
	var runs atomic.Int32
	s := &blockedCommitSource{first: make(chan struct{}), renewed: make(chan struct{}), applied: make(chan struct{})}
	s.Source = f.source(b, func(ctx context.Context, n int) (int, error) {
		if runs.Add(1) == 1 {
			close(handler)
		}
		select {
		case <-allow:
			return n * n, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}).(tableworker.Source)
	stop, done := runFaultResident(t, f, s)
	awaitFault(t, handler)
	blocker, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer blocker.Rollback()
	_, err = blocker.ExecContext(f.ctx, "SELECT pool FROM "+b.Schema+".control FOR UPDATE")
	check(t, err)
	close(allow)
	awaitFault(t, s.first)
	select {
	case <-s.renewed:
	case <-time.After(1800 * time.Millisecond):
		check(t, blocker.Rollback())
		stop()
		awaitFault(t, done)
		_, maintenanceErr := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
		var lost int
		check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+b.Schema+".attempts WHERE data#>>'{End,Reason}'='lost'").Scan(&lost))
		t.Fatalf("commit consumed lease: commits=%d verified=%d renewed=%d lost=%d maintenance=%v", s.commits.Load(), s.resolves.Load(), s.renewals.Load(), lost, maintenanceErr)
	}
	check(t, blocker.Rollback())
	awaitFault(t, s.applied)
	stop()
	awaitFault(t, done)
	if runs.Load() != 1 || s.commits.Load() != 2 || s.resolves.Load() != 1 || s.renewals.Load() != 1 {
		t.Fatal(runs.Load(), s.commits.Load(), s.resolves.Load(), s.renewals.Load())
	}
	f.assertResult(1, 1, 0)
	var attempts, submitted int
	check(t, f.b.DB.QueryRow("SELECT count(*),count(*) FILTER(WHERE data#>>'{End,Reason}'='submitted') FROM "+b.Schema+".attempts").Scan(&attempts, &submitted))
	if attempts != 1 || submitted != 1 {
		t.Fatal(attempts, submitted)
	}
}

// 查证可以越过控制锁，但不能绕过正在写回的同一任务。
func TestResolveCommitWaitsForJob(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.table.SingleRowFinish = true
	f.scheduler()
	f.submit(1)
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	entered, allow := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(allow) })
	defer release()
	finish := f.mapping.Finish
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		w, err := finish(ctx, tx, row, out)
		close(entered)
		select {
		case <-allow:
			return w, err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	src := f.source(f.b, nil)
	observer := f.source(f.b2, nil)
	got, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if got.Execution == nil {
		t.Fatal(got)
	}
	c := task.Completion{Execution: *got.Execution, Outcome: task.Succeeded, Output: []byte("1")}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if d, err := src.Commit(f.ctx, c); err != nil || d != task.Applied {
			t.Error(d, err)
		}
	}()
	awaitFault(t, entered)
	ctx, cancel := context.WithTimeout(f.ctx, 150*time.Millisecond)
	d, err := observer.ResolveCommit(ctx, c.Execution.ID)
	cancel()
	release()
	awaitFault(t, done)
	if d != task.Unknown || err == nil {
		t.Fatal("resolution crossed uncommitted Finish", d, err)
	}
	if d, err := observer.ResolveCommit(f.ctx, c.Execution.ID); d != task.Applied || err != nil {
		t.Fatal(d, err)
	}
	f.assertResult(1, 1, 0)
}
