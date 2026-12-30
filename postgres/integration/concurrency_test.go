package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestIndependentAttempts(t *testing.T) {
	f := setup(t, true)
	id := f.submit(1).TaskID
	f.submit(2)
	a := f.allocation(1, 2, f.session("local", protocol.Resident))
	f.install(a)
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	finish := f.mapping.Finish
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		if row.TaskID == id {
			once.Do(func() { close(started) })
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-release:
			}
		}
		return finish(ctx, tx, row, out)
	}
	src := f.source(f.b2, nil)
	claim := func() task.Execution {
		r, err := src.Claim(f.ctx, request(a.Grants[0]))
		check(t, err)
		if r.Execution == nil {
			t.Fatal(r)
		}
		return *r.Execution
	}
	x, y := claim(), claim()
	revision := func() int {
		var n int
		check(t, f.b.DB.QueryRow("SELECT revision FROM "+f.b.Schema+".control").Scan(&n))
		return n
	}
	before := revision()
	done := make(chan error, 1)
	go func() {
		_, err := src.Commit(f.ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
		done <- err
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatal("commit did not block", err)
	case <-time.After(3 * time.Second):
		t.Fatal("commit not started")
	}
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	updated, d, err := src.Renew(ctx, task.Renewal{RequestID: "renew", Execution: y})
	check(t, err)
	if d != task.Applied {
		t.Fatal(d)
	}
	check(t, src.ReportProgress(ctx, updated, task.Progress{Stage: "writing"}))
	d, err = src.Commit(ctx, task.Completion{Execution: updated, Outcome: task.Succeeded, Output: []byte("4")})
	check(t, err)
	if d != task.Applied {
		t.Fatal(d)
	}
	unblock()
	check(t, <-done)
	if revision() != before {
		t.Fatal("independent attempts rewrote grant revision")
	}
	f.assertResult(1, 1, 0)
	f.assertResult(2, 1, 0)
}

func TestSlowFinishCrossesLease(t *testing.T) {
	f := setup(t, true)
	f.submit(4)
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	normal := f.source(f.b, nil)
	finish := f.mapping.Finish
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		w, err := finish(ctx, tx, row, out)
		if err == nil {
			_, err = tx.ExecContext(ctx, "SELECT pg_sleep(0.45)")
		}
		return w, err
	}
	f.b2.LeaseDuration = 350 * time.Millisecond
	slow := f.source(f.b2, nil)
	r, err := slow.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	c := task.Completion{Execution: *r.Execution, Outcome: task.Succeeded, Output: []byte("16")}
	if d, err := slow.Commit(f.ctx, c); err == nil || d != task.Unknown {
		t.Fatal(d, err)
	}
	if d, err := normal.ResolveCommit(f.ctx, c.Execution.ID); err != nil || d != task.Lost {
		t.Fatal(d, err)
	}
	var writes int
	check(t, f.b.DB.QueryRow("SELECT writes FROM "+f.name).Scan(&writes))
	if writes != 0 {
		t.Fatal(writes)
	}
	report, err := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
	check(t, err)
	if report.Reclaimed != 1 {
		t.Fatal(report)
	}
	r, err = normal.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if r.Execution == nil || r.Execution.ID == c.Execution.ID {
		t.Fatal(r)
	}
	c.Execution = *r.Execution
	d, err := normal.Commit(f.ctx, c)
	check(t, err)
	if d != task.Applied {
		t.Fatal(d)
	}
	f.assertResult(4, 1, 0)
}

func TestIdleWatchWakesAfterClaim(t *testing.T) {
	f := setup(t, true)
	id := f.submit(2).TaskID
	a := f.allocation(1, 1, f.session("local", protocol.Resident))
	f.install(a)
	src := f.source(f.b2, nil)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	watch, err := src.Watch(ctx, a.Grants[0].Session)
	check(t, err)
	time.Sleep(360 * time.Millisecond)
	r, err := src.Claim(ctx, request(a.Grants[0]))
	check(t, err)
	m, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	_, err = m.Cancel(ctx, id, 1, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
		return tx.ExecContext(ctx, "UPDATE "+f.name+" SET eligible=false WHERE id=$1", id)
	})
	check(t, err)
	select {
	case msg := <-watch:
		if msg.Execution != r.Execution.ID || msg.Reason != task.CancelRequested {
			t.Fatal(msg)
		}
	case <-time.After(time.Second):
		t.Fatal("idle polling delay after claim")
	}
}

func TestClaimRefreshAndConfirmedRejection(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates = true
	s := f.session("s", protocol.Spot)
	old := f.allocation(1, 1, s)
	f.install(old)
	src := f.source(f.b2, nil)
	_, err := src.Claim(f.ctx, request(old.Grants[0]))
	check(t, err)
	f.submit(1)
	next := f.allocation(2, 1, s, f.session("local", protocol.Resident))
	f.install(next)
	req := request(old.Grants[0])
	r, err := src.Claim(f.ctx, req)
	if err == nil || r.Decision != task.NotApplied || r.Reason != task.GrantInvalid {
		t.Fatal(r, err)
	}
	req.LookupOnly = true
	r, err = src.Claim(f.ctx, req)
	check(t, err)
	if r.Reason != task.GrantInvalid || r.Decision != task.NotApplied {
		t.Fatal(r)
	}
	r, err = src.Claim(f.ctx, request(next.Grants[0]))
	check(t, err)
	if r.Reason != task.ResidentReserved || r.Execution != nil {
		t.Fatal(r)
	}
	r, err = src.Claim(f.ctx, request(next.Grants[1]))
	check(t, err)
	if r.Execution == nil {
		t.Fatal("resident slot lost")
	}
}

// 两个连接池同时争抢，竞价会话数超过总任务数，常驻前四个位置必须完整保留。
func TestMixedPriorityAcrossPools(t *testing.T) {
	f := setup(t, true)
	f.table.ParallelClaims = true
	f.table.UniqueCandidates = true
	f.scheduler()
	for n := 1; n <= 12; n++ {
		f.submit(n)
	}
	var sessions []protocol.Session
	total := 36
	if os.Getenv("YOMI_SPOT_MIXED_500") == "1" {
		total = 500
	}
	for i := range total {
		kind := protocol.Spot
		if i < 4 {
			kind = protocol.Resident
		}
		sessions = append(sessions, f.session(fmt.Sprint(i), kind))
	}
	a := f.allocation(1, 1, sessions...)
	f.install(a)
	sources := []pgqueue.TableSource{f.source(f.b, nil), f.source(f.b2, nil)}
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]task.ClaimResult, len(sessions))
	stats := make([]pgqueue.ClaimStats, len(sessions))
	for i, g := range a.Grants {
		wg.Go(func() {
			<-start
			var err error
			results[i], err = sources[i%2].Claim(pgqueue.MeasureClaim(f.ctx, &stats[i]), request(g))
			if err != nil {
				t.Error(err)
			}
		})
	}
	started := time.Now()
	close(start)
	wg.Wait()
	t.Logf("mixed concurrent claims=%d resident=4 elapsed=%v", total, time.Since(started))
	seen := map[string]bool{}
	var parallelResidents, parallelSpots int
	for i, r := range results {
		if stats[i].Parallel && r.Execution != nil {
			if i < 4 {
				parallelResidents++
			} else {
				parallelSpots++
			}
		}
		if r.Execution == nil {
			if i < 4 || r.Decision != task.NotApplied || r.Reason != task.NoMatchingWork && r.Reason != task.ResidentReserved {
				t.Fatal(i, r)
			}
			continue
		}
		x := *r.Execution
		id := x.ID.TaskID
		if x.ID.Session != sessions[i] || seen[id] || (id <= "T0004") != (i < 4) {
			t.Fatal(i, id)
		}
		seen[id] = true
		d, err := sources[(i+1)%2].Commit(f.ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
		if err != nil || d != task.Applied {
			t.Fatal(d, err)
		}
	}
	if len(seen) != 12 || parallelResidents != 4 || parallelSpots == 0 {
		t.Fatal(seen, parallelResidents, parallelSpots)
	}
}

func TestPreflightReadOnly(t *testing.T) {
	f := setup(t, true)
	f.submit(1)
	check(t, pgqueue.Preflight(f.ctx, f.b, f.table))
	var count int
	check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.b.Schema+".control").Scan(&count))
	if count != 0 {
		t.Fatal("preflight created control row")
	}
	_, err := f.b.DB.Exec("DELETE FROM " + f.b.Schema + ".queue_migrations WHERE version LIKE '%007%'")
	check(t, err)
	if err := pgqueue.Preflight(f.ctx, f.b, f.table); err == nil {
		t.Fatal("missing migration accepted")
	}
}

func TestRenewWhileAnotherClaimLoads(t *testing.T) {
	f := setup(t, true)
	f.submit(1)
	id := f.submit(2).TaskID
	a := f.allocation(1, 2, f.session("r", protocol.Resident))
	f.install(a)
	wait, loading := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(wait) })
	defer unblock()
	load := f.mapping.Load
	var once sync.Once
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		if row.TaskID == id {
			once.Do(func() { close(loading) })
			select {
			case <-wait:
			case <-ctx.Done():
				return 0, "", ctx.Err()
			}
		}
		return load(ctx, tx, row)
	}
	src := f.source(f.b2, nil)
	x, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	done := make(chan error, 1)
	go func() { _, err := src.Claim(f.ctx, request(a.Grants[0])); done <- err }()
	select {
	case <-loading:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
		t.Fatal("no second load")
	}
	ctx, cancel := context.WithTimeout(f.ctx, time.Second)
	defer cancel()
	y, d, err := src.Renew(ctx, task.Renewal{Execution: *x.Execution, RequestID: "renew"})
	unblock()
	check(t, <-done)
	if err != nil || d != task.Applied || !y.ExpiresAt.After(x.Execution.ExpiresAt) {
		t.Fatal(d, err)
	}
}

func TestInFlightRenewalCannotFreeSpotSlot(t *testing.T) {
	f := setup(t, true)
	f.submit(1)
	f.submit(2)
	a := f.allocation(1, 1, f.session("s", protocol.Spot))
	f.install(a)
	f.b2.LeaseDuration = 350 * time.Millisecond
	src := f.source(f.b2, nil)
	x, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	// 另一连接已写入续期，延迟 COMMIT 使第二笔领取的快照读到旧期限。
	tx, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer tx.Rollback()
	var pid int
	check(t, tx.QueryRow("SELECT pg_backend_pid()").Scan(&pid))
	_, err = tx.Exec("UPDATE "+f.b.Schema+".attempts SET data=jsonb_set(data,'{Execution,ExpiresAt}',to_jsonb($1::text)) WHERE id=$2", time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano), x.Execution.ID.AttemptID)
	check(t, err)
	time.Sleep(time.Until(x.Execution.ExpiresAt) + 30*time.Millisecond)
	done := make(chan error, 1)
	var r task.ClaimResult
	go func() { var claimErr error; r, claimErr = src.Claim(f.ctx, request(a.Grants[0])); done <- claimErr }()
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
			<-done
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var blocked bool
		check(t, f.b.DB.QueryRow("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))", pid).Scan(&blocked))
		if blocked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("claim did not wait for renewal")
		}
		time.Sleep(10 * time.Millisecond)
	}
	check(t, tx.Commit())
	tx = nil
	check(t, <-done)
	if r.Execution != nil || r.Reason != task.SessionFull || r.Decision != task.NotApplied {
		t.Fatal("slot was reused", r)
	}
}

func TestWatchRevokedBeforeFirstPoll(t *testing.T) {
	f := setup(t, true)
	f.submit(1)
	session := f.session("r", protocol.Resident)
	a := f.allocation(1, 1, session)
	f.install(a)
	src := f.source(f.b2, nil)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	events, err := src.Watch(ctx, session)
	check(t, err)
	x, err := src.Claim(ctx, request(a.Grants[0]))
	check(t, err)
	check(t, f.q.Recovery.Recover(ctx, task.Invalidation{Session: session, NotificationID: "gone"}))
	select {
	case ev := <-events:
		if ev.Execution != x.Execution.ID || ev.Reason != task.Revoked {
			t.Fatal(ev)
		}
	case <-time.After(time.Second):
		t.Fatal("revocation lost")
	}
}

func TestMissingTaskIsNotAnUncertainCommit(t *testing.T) {
	both(t, func(f *fixture) {
		src := f.source(f.b, nil)
		x := task.Execution{ID: task.ExecutionID{TaskID: "absent", AttemptID: "not-created", Session: f.session("r", protocol.Resident)}}
		d, err := src.Commit(f.ctx, task.Completion{Execution: x, Outcome: task.Succeeded})
		if err != nil || d != task.Lost {
			f.t.Fatal(d, err)
		}
	})
}
