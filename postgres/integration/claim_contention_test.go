package integration

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 一个正在 Load 的竞价事务占满小池的普通领取预算。后续同来源请求
// 应在借连接之前超时，已经在跑的常驻任务仍能续期。释放后重试原请求。
func TestLaneBudgetDuringBlockedLoad(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	for i := 1; i <= 5; i++ {
		f.submit(i)
	}
	a := f.allocation(1, 1, f.session("r", protocol.Resident), f.session("a", protocol.Spot), f.session("b", protocol.Spot))
	f.install(a)
	f.b2.DB.SetMaxOpenConns(4)
	src := f.source(f.b2, nil)
	held, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if held.Execution == nil {
		t.Fatal(held)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	mark := sync.OnceFunc(func() { close(entered) })
	load := f.mapping.Load
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		mark()
		select {
		case <-resume:
			return load(ctx, tx, row)
		case <-ctx.Done():
			return 0, "", ctx.Err()
		}
	}
	slow := f.source(f.b2, nil)
	ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	done := make(chan struct{})
	var first task.ClaimResult
	var firstErr error
	go func() {
		defer close(done)
		first, firstErr = slow.Claim(ctx, request(a.Grants[1]))
	}()
	release := sync.OnceFunc(func() { close(resume); <-done })
	defer release()
	select {
	case <-entered:
	case <-done:
		t.Fatal(first, firstErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	req := request(a.Grants[2])
	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	var stats pgqueue.ClaimStats
	got, err := src.Claim(pgqueue.MeasureClaim(short, &stats), req)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || got.Execution != nil || stats.Wait == 0 || stats.Begin != 0 {
		t.Fatal("unexpected SQL attempt while waiting for admission", got, err, stats)
	}
	next, d, err := src.Renew(ctx, task.Renewal{Execution: *held.Execution, RequestID: "renew"})
	check(t, err)
	if d != task.Applied || !next.ExpiresAt.After(held.Execution.ExpiresAt) {
		t.Fatal("renewal blocked by admission", d)
	}
	release()
	check(t, firstErr)
	second, err := src.Claim(ctx, req)
	check(t, err)
	if first.Execution == nil || second.Execution == nil || first.Execution.ID.TaskID == second.Execution.ID.TaskID {
		t.Fatal(first, second)
	}
	if s := f.b2.DB.Stats(); s.WaitCount != 0 || s.InUse != 0 {
		t.Fatalf("unexpected pool usage after release: %+v", s)
	}
}

// T0001 属于常驻保护前缀，T0002 是首个竞价候选。两个锁都在选行前释放。
// 先过滤再 OFFSET 会误跳到 T0004，丢弃快照提示则会拿到 T0002。
func TestParallelClaimProtectedSnapshot(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	for i := 1; i <= 4; i++ {
		f.submit(i)
	}
	a := f.allocation(1, 1, f.session("resident", protocol.Resident), f.session("spot", protocol.Spot))
	f.install(a)
	key, err := json.Marshal(a.Queue)
	check(t, err)
	held, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer held.Rollback()
	for _, id := range []string{"T0001", "T0002"} {
		_, err = held.ExecContext(f.ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1,hashtextextended($2,0)))", id, string(key))
		check(t, err)
	}
	list := f.table.List
	unlock := sync.OnceValue(held.Rollback)
	f.table.List = func(ctx context.Context, q protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		if err := unlock(); err != nil {
			return pgqueue.CandidateQuery{}, err
		}
		return list(ctx, q)
	}
	src := f.source(f.b2, nil)
	var st pgqueue.ClaimStats
	spot, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &st), request(a.Grants[1]))
	check(t, err)
	if !st.Parallel || st.Protected != 1 || spot.Execution == nil || spot.Execution.ID.TaskID != "T0003" {
		t.Fatal("protected prefix and occupied candidates overlapped", spot, st)
	}
	head, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if head.Execution == nil || head.Execution.ID.TaskID != "T0001" {
		t.Fatal("hint survived rollback", head)
	}
}

// A 已抢到队首但尚未提交。B 取得可重复读快照后、选行之前，A 提交或回滚。
// 不依赖睡眠或压测时的碰撞概率，两个领取使用不同的真实连接池。
func TestParallelClaimSnapshotOverlap(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "commit"
		if rollback {
			name = "rollback"
		}
		t.Run(name, func(t *testing.T) {
			f := setup(t, true)
			f.table = f.table.WithParallelClaims()
			f.scheduler()
			for i := 1; i <= 3; i++ {
				f.submit(i)
			}
			a := f.allocation(1, 1, f.session("a", protocol.Spot), f.session("b", protocol.Spot), f.session("c", protocol.Spot))
			f.install(a)
			ctx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
			defer cancel()
			locked, release := make(chan struct{}), make(chan struct{})
			selected, proceed := make(chan struct{}), make(chan struct{})
			markLocked := sync.OnceFunc(func() { close(locked) })
			markSelected := sync.OnceFunc(func() { close(selected) })
			load := f.mapping.Load
			injected := errors.New("injected load rollback")
			f.mapping.Load = func(ctx context.Context, tx *sql.Tx, row pgqueue.Row) (int, pgqueue.LoadStatus, error) {
				markLocked()
				select {
				case <-release:
				case <-ctx.Done():
					return 0, "", ctx.Err()
				}
				if rollback {
					return 0, "", injected
				}
				return load(ctx, tx, row)
			}
			first := f.source(f.b, nil)
			f.mapping.Load = load
			list := f.table.List
			f.table.List = func(ctx context.Context, q protocol.QueueRef) (pgqueue.CandidateQuery, error) {
				markSelected()
				select {
				case <-proceed:
				case <-ctx.Done():
					return pgqueue.CandidateQuery{}, ctx.Err()
				}
				return list(ctx, q)
			}
			second := f.source(f.b2, nil)
			f.table.List = list
			third := f.source(f.b, nil)
			type outcome struct {
				r   task.ClaimResult
				err error
			}
			call := func(ctx context.Context, src pgqueue.TableSource, req task.ClaimRequest) <-chan outcome {
				ch := make(chan outcome, 1)
				go func() { r, err := src.Claim(ctx, req); ch <- outcome{r, err} }()
				return ch
			}
			wait := func(ch <-chan struct{}) {
				t.Helper()
				select {
				case <-ch:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			one := call(ctx, first, request(a.Grants[0]))
			wait(locked)
			var stats pgqueue.ClaimStats
			req := request(a.Grants[1])
			two := call(pgqueue.MeasureClaim(ctx, &stats), second, req)
			wait(selected)
			// 两个普通名额都被占用。查证应独立封存空决定，不能分配任务。
			late := request(a.Grants[2])
			lookup := late
			lookup.LookupOnly = true
			probe, stop := context.WithTimeout(ctx, time.Second)
			decision, probeErr := third.Claim(probe, lookup)
			stop()
			close(release)
			got1 := <-one
			close(proceed)
			got2 := <-two
			if probeErr != nil || decision.Decision != task.NotApplied || decision.Execution != nil {
				t.Fatal("lookup waited behind new claims or allocated work", decision, probeErr)
			}
			delayed, err := third.Claim(ctx, late)
			check(t, err)
			if delayed.Decision != task.NotApplied || delayed.Execution != nil {
				t.Fatal("late claim ignored sealed decision", delayed)
			}
			want := "T0003"
			if rollback {
				if !errors.Is(got1.err, injected) || got1.r.Execution != nil {
					t.Fatal(got1)
				}
				want = "T0001"
			} else if got1.err != nil || got1.r.Execution == nil || got1.r.Execution.ID.TaskID != "T0001" {
				t.Fatal(got1)
			}
			if got2.err != nil || got2.r.Execution == nil || got2.r.Execution.ID.TaskID != "T0002" || !stats.Parallel || stats.Conflicts != 0 {
				t.Fatal("unexpected re-selection or retry", got2, stats)
			}
			replay, err := third.Claim(ctx, req)
			check(t, err)
			if replay.Execution == nil || replay.Execution.ID != got2.r.Execution.ID {
				t.Fatal("lost receipt", replay)
			}
			got3, err := third.Claim(ctx, request(a.Grants[2]))
			check(t, err)
			if got3.Execution == nil || got3.Execution.ID.TaskID != want {
				t.Fatal("priority or rollback lost", got3)
			}
		})
	}
}
