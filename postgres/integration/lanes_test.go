package integration

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestParallelClaimFenceAndQuota(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates, f.table.ParallelClaims = true, true
	f.scheduler()
	for i := range 5 {
		f.submit(i + 1)
	}
	s1, s2 := f.session("a", protocol.Spot), f.session("b", protocol.Spot)
	a := f.allocation(1, 1, s1, s2)
	f.install(a)
	entered := make(chan struct{}, 2)
	proceed := make(chan struct{})
	var count atomic.Int32
	load := f.mapping.Load
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		n, d, err := load(ctx, tx, r)
		if err == nil && count.Add(1) <= 2 {
			entered <- struct{}{}
			select {
			case <-proceed:
			case <-ctx.Done():
				return 0, "", ctx.Err()
			}
		}
		return n, d, err
	}
	sources := []pgqueue.TableSource{f.source(f.b, nil), f.source(f.b2, nil)}
	var wg sync.WaitGroup
	var got [2]task.ClaimResult
	var stats [2]pgqueue.ClaimStats
	reqs := []task.ClaimRequest{request(a.Grants[0]), request(a.Grants[1])}
	for i := range 2 {
		wg.Go(func() {
			var err error
			got[i], err = sources[i].Claim(pgqueue.MeasureClaim(f.ctx, &stats[i]), reqs[i])
			if err != nil {
				t.Error(err)
			}
		})
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			close(proceed)
			wg.Wait()
			t.Fatal("independent transactions did not overlap")
		}
	}
	close(proceed)
	wg.Wait()
	for i, s := range stats {
		if !s.Parallel || s.Load <= 0 || s.Write <= 0 || s.Bind <= 0 || got[i].Execution == nil {
			t.Fatal(s, got[i])
		}
	}
	if got[0].Execution.ID.TaskID == got[1].Execution.ID.TaskID {
		t.Fatal("duplicate")
	}
	for i := range 2 {
		r, err := sources[1-i].Claim(f.ctx, reqs[i])
		if err != nil || r.Execution == nil || r.Execution.ID != got[i].Execution.ID {
			t.Fatal("replay", r, err)
		}
		r, err = sources[1-i].Claim(f.ctx, request(a.Grants[i]))
		if err != nil || r.Execution != nil || r.Decision != task.NotApplied {
			t.Fatal("quota", r, err)
		}
	}
	// 替换有在途执行的旧会话，不能把它的竞价额度重新发放。
	next := f.allocation(2, 1, s1, f.session("c", protocol.Spot))
	f.install(next)
	var st pgqueue.ClaimStats
	r, err := sources[0].Claim(pgqueue.MeasureClaim(f.ctx, &st), request(next.Grants[1]))
	if err != nil || r.Execution != nil || st.Parallel {
		t.Fatal("old execution ignored", st, r, err)
	}
	r, err = sources[0].Claim(f.ctx, request(a.Grants[1]))
	if err == nil || r.Execution != nil || r.Reason != task.GrantInvalid {
		t.Fatal("revoked", r, err)
	}
	for i := range 2 {
		d, err := sources[i].Commit(f.ctx, task.Completion{Execution: *got[i].Execution, Outcome: task.Succeeded, Output: []byte("1")})
		if err != nil || d != task.Applied {
			t.Fatal("execution incorrectly revoked", d, err)
		}
	}
}

func TestParallelSameSessionAndLookup(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates, f.table.ParallelClaims = true, true
	f.scheduler()
	f.submit(1)
	f.submit(2)
	a := f.allocation(1, 1, f.session("a", protocol.Spot), f.session("b", protocol.Spot))
	f.install(a)
	sources := []pgqueue.TableSource{f.source(f.b, nil), f.source(f.b2, nil)}
	late := request(a.Grants[0])
	lookup := late
	lookup.LookupOnly = true
	for i, r := range []task.ClaimRequest{lookup, late} {
		got, err := sources[i].Claim(f.ctx, r)
		if err != nil || got.Decision != task.NotApplied || got.Execution != nil {
			t.Fatal(got, err)
		}
	}
	var n atomic.Int32
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			got, err := sources[i%2].Claim(f.ctx, request(a.Grants[0]))
			if err != nil {
				t.Error(err)
			}
			if got.Execution != nil {
				n.Add(1)
			}
		})
	}
	wg.Wait()
	if n.Load() != 1 {
		t.Fatal("same session overallocated", n.Load())
	}
}

func TestSingleRowFinishRollbackAndRetryPriority(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates, f.table.ParallelClaims, f.table.SingleRowFinish = true, true, true
	f.table.RetryPriorityStep = 2
	f.scheduler()
	f.submit(1)
	a := f.allocation(1, 1, f.session("a", protocol.Spot), f.session("b", protocol.Spot))
	f.install(a)
	injected := errors.New("rollback")
	var calls int
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, res pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		calls++
		if res.NextPriority != -2 || res.FailureCount != 1 || res.Outcome != task.Retryable {
			t.Fatal(res)
		}
		_, err := tx.ExecContext(ctx, "UPDATE "+f.name+" SET writes=writes+1,answer=$2 WHERE id=$1 AND version=$3", r.TaskID, res.NextPriority, r.Version)
		if calls == 1 {
			return "", injected
		}
		return pgqueue.Written, err
	}
	src := f.source(f.b2, nil)
	r, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if r.Execution == nil {
		t.Fatal(r)
	}
	c := task.Completion{Execution: *r.Execution, Outcome: task.Retryable}
	if _, err = src.Commit(f.ctx, c); !errors.Is(err, injected) {
		t.Fatal(err)
	}
	if d, err := src.ResolveCommit(f.ctx, r.Execution.ID); err != nil || d != task.NotApplied {
		t.Fatal(d, err)
	}
	for range 2 {
		if d, err := src.Commit(f.ctx, c); err != nil || d != task.Applied {
			t.Fatal(d, err)
		}
	}
	var writes, p int
	check(t, f.b.DB.QueryRow("SELECT writes,answer FROM "+f.name).Scan(&writes, &p))
	if calls != 2 || writes != 1 || p != -2 {
		t.Fatal(calls, writes, p)
	}
}

func TestBindWorkerAndTableGuards(t *testing.T) {
	f := setup(t, true)
	h := func(_ context.Context, n int) (int, error) { return n, nil }
	b := worker.Bindings{Control: testkit.Local{}}
	got, err := tableworker.BindWorker(f.ctx, b, f.b, f.table, f.mapping, h)
	check(t, err)
	if got.Config.Pool != pool || got.Tasks == nil {
		t.Fatal("missing binding")
	}
	if _, err = tableworker.BindWorker(f.ctx, got, f.b, f.table, f.mapping, h); err == nil {
		t.Fatal("overwrote task source")
	}
	b.Config.Pool.Name = "other"
	if _, err = tableworker.BindWorker(f.ctx, b, f.b, f.table, f.mapping, h); err == nil {
		t.Fatal("conflicting pool")
	}
	f.table.ParallelClaims = true
	if _, err = pgqueue.OpenMappedScheduler(f.ctx, f.b, f.table, f.mapping); err == nil {
		t.Fatal("parallel without uniqueness")
	}
	f.table.UniqueCandidates = true
	f.table.RetryPriorityStep = -1
	if _, err = pgqueue.OpenMappedScheduler(f.ctx, f.b, f.table, f.mapping); err == nil {
		t.Fatal("negative priority step")
	}
}

func TestParallelRevocationWhileLoading(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates, f.table.ParallelClaims = true, true
	f.scheduler()
	f.submit(1)
	a := f.allocation(1, 1, f.session("one", protocol.Spot), f.session("two", protocol.Spot))
	f.install(a)
	load := f.mapping.Load
	entered, release := make(chan struct{}), make(chan struct{})
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		close(entered)
		select {
		case <-ctx.Done():
			return 0, "", ctx.Err()
		case <-release:
		}
		return load(ctx, tx, row)
	}
	src := f.source(f.b2, nil)
	result := make(chan task.ClaimResult, 1)
	go func() {
		r, err := src.Claim(f.ctx, request(a.Grants[0]))
		if err != nil {
			t.Error(err)
		}
		result <- r
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("Load not entered")
	}
	req := task.AdmissionRequest{Allocation: f.allocation(2, 1)}
	req.Review = task.BindReview(req, time.Now().Add(time.Minute), 0)
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Millisecond)
	_, err := f.q.Admission.ApplyAdmission(ctx, req)
	timedOut := ctx.Err() != nil
	cancel()
	close(release)
	r := <-result
	if err == nil || !timedOut || r.Execution == nil {
		t.Fatal("withdrawal overtook uncommitted grant", err, r)
	}
	// 取消等待不能残留持锁连接。新事务必须能撤权，旧执行仍可完成。
	_, err = f.q.Admission.ApplyAdmission(f.ctx, req)
	check(t, err)
	if next, err := src.Claim(f.ctx, request(a.Grants[1])); err == nil || next.Execution != nil || next.Reason != task.GrantInvalid {
		t.Fatal("stale grant", next, err)
	}
	d, err := src.Commit(f.ctx, task.Completion{Execution: *r.Execution, Outcome: task.Succeeded, Output: []byte("1")})
	if err != nil || d != task.Applied {
		t.Fatal("lost prior attempt", d, err)
	}
	f.assertResult(1, 1, 0)
}

func TestInvalidCandidateFallsBackToSerializable(t *testing.T) {
	f := setup(t, true)
	f.table.UniqueCandidates, f.table.ParallelClaims = true, true
	f.scheduler()
	f.submit(1)
	a := f.allocation(1, 1, f.session("a", protocol.Spot), f.session("b", protocol.Spot))
	f.install(a)
	f.mapping.Load = func(context.Context, *sql.Tx, pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		return 0, pgqueue.InvalidRow, nil
	}
	finish := f.mapping.Finish
	calls := 0
	f.mapping.Finish = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row, r pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		var level string
		check(t, tx.QueryRowContext(ctx, "SHOW transaction_isolation").Scan(&level))
		if level != "serializable" || r.Cause != task.InvalidInput {
			t.Fatal(level, r)
		}
		calls++
		return finish(ctx, tx, row, r)
	}
	src := f.source(f.b2, nil)
	var stats pgqueue.ClaimStats
	r, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &stats), request(a.Grants[0]))
	if err != nil || r.Execution != nil || r.Reason != task.CandidateFinalized || calls != 1 || stats.Parallel {
		t.Fatal(r, err, calls, stats)
	}
}
