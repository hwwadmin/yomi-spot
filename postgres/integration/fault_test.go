package integration

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/task/tasktest"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestDatabaseFailureBeforeCommit(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(3)
		a := f.allocation(1, 1, f.session("r", protocol.Resident))
		f.install(a)
		src := f.source(f.b2, nil)
		r := request(a.Grants[0])
		x := *tasktest.ClaimReplay(t, ctx, src, r).Execution
		// 延迟约束触发器在 COMMIT 才失败，确保领域更新、标准结果与释放执行权全部回滚。
		s := f.b.Schema
		_, err := f.b.DB.Exec("CREATE FUNCTION " + s + `.break_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'injected commit fault'; END $$;
 CREATE CONSTRAINT TRIGGER fail_end AFTER UPDATE ON ` + s + ".attempts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + s + ".break_commit()")
		check(t, err)
		c := task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("9")}
		if d, err := src.Commit(ctx, c); err == nil || d == task.Applied {
			t.Fatal(d, err)
		}
		fresh := f.source(f.b, nil)
		if d, err := fresh.ResolveCommit(ctx, x.ID); err != nil || d != task.NotApplied {
			t.Fatal("wrong resolution", d, err)
		}
		if f.p != nil {
			st, err := f.p.Query(ctx, f.refs[3])
			check(t, err)
			if st.Phase != task.Running || st.ResultState != task.ResultUnavailable {
				t.Fatal(st)
			}
		} else {
			var n int
			check(t, f.b.DB.QueryRow("SELECT writes FROM "+f.name).Scan(&n))
			if n != 0 {
				t.Fatal("partial business write")
			}
		}
		_, err = f.b.DB.Exec("DROP TRIGGER fail_end ON " + s + ".attempts")
		check(t, err)
		tasktest.CommitReplay(t, ctx, fresh, c)
		f.assertResult(3, 1, 0)
	})
}

func TestDefaultRetryBudgetAndChange(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		e, _ := f.runController("defaults")
		cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}
		deps := engine.PoolDependencies{Queue: f.q}
		_, err := e.ApplyPool(ctx, cfg, deps)
		check(t, err)
		started := make(chan struct{}, 4)
		release := make(chan struct{})
		h := func(ctx context.Context, n int) (int, error) {
			select {
			case started <- struct{}{}:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			select {
			case <-release:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
			return 0, errors.New("business failure")
		}
		f.launch(e, nil, h, nil)
		f.submit(1)
		next := func() {
			select {
			case <-started:
			case <-time.After(6 * time.Second):
				t.Fatal("missing attempt")
			}
		}
		next()
		cfg.Retry.MaxAttempts = 1
		_, err = e.ApplyPool(ctx, cfg, deps)
		check(t, err)
		for i := 1; i <= 3; i++ {
			release <- struct{}{}
			f.until(e, "failure committed", func(v engine.PoolView) bool {
				var failures int
				var delay float64
				var terminal bool
				err := f.b.DB.QueryRow("SELECT (data->>'FailureCount')::int,extract(epoch from ((data->>'RetryAt')::timestamptz-(data->>'UpdatedAt')::timestamptz)),terminal FROM "+f.b.Schema+".jobs WHERE task_id=$1", f.refs[1].TaskID).Scan(&failures, &delay, &terminal)
				check(t, err)
				if failures != i {
					return false
				}
				if terminal != (i == 3) || i < 3 && delay != float64(i) {
					t.Fatalf("failure=%d delay=%f terminal=%v", i, delay, terminal)
				}
				return true
			})
			if i < 3 {
				next()
			}
		}
		f.submit(2)
		next()
		release <- struct{}{}
		f.until(e, "new retry plan", func(v engine.PoolView) bool {
			var n int
			check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.b.Schema+".jobs WHERE terminal AND (data->>'FailureCount')::int=1").Scan(&n))
			return n == 1
		})
	})
}

func TestTablePaginationAndTransactionRetry(t *testing.T) {
	f := setup(t, true)
	_, err := f.b.DB.Exec("INSERT INTO " + f.name + "(id,n,eligible) SELECT lpad(n::text,5,'0'),n,n>256 FROM generate_series(1,260)n")
	check(t, err)
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id task_id,version::text,eligible,n%2 AS priority FROM " + f.name + " WHERE NOT done AND n>=$1", Args: []any{1}}, nil
	}
	f.scheduler()
	d, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "all"})
	check(t, err)
	if len(d.Groups) != 1 || d.Groups[0].Ready != 4 {
		t.Fatal("partial candidate set", d.Groups)
	}
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	load := f.mapping.Load
	calls := 0
	f.mapping.Load = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		calls++
		if calls == 1 {
			_, err := tx.ExecContext(ctx, "DO $$ BEGIN RAISE SQLSTATE '40001'; END $$")
			return 0, "", err
		}
		return load(ctx, tx, r)
	}
	src := f.source(f.b2, nil)
	got, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if calls != 2 || got.Execution == nil || got.Execution.ID.TaskID != "00257" {
		t.Fatal("ordering or conflict retry failed", calls)
	}
	// 从独立连接 NOWAIT 取得同行，处理器调用时 Load 已释放锁。
	handler := src.(worker.BoundSource).Handlers()[0]
	tx, err := f.b.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer tx.Rollback()
	_, err = tx.Exec("SELECT id FROM " + f.name + " WHERE n=257 FOR UPDATE NOWAIT")
	check(t, err)
	_, err = handler.Handle(f.ctx, got.Payload.Input)
	check(t, err)
	check(t, tx.Rollback())
	binding := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: "r"}, Control: testkit.Local{}, Tasks: src, Handlers: []worker.Binding{handler}}
	if err = worker.New().Run(f.ctx, binding); err == nil {
		t.Fatal("duplicate handler source accepted")
	}
}

func TestLateRequestAndLeaseBoundary(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(4)
		a := f.allocation(1, 1, f.session("r", protocol.Resident))
		f.install(a)
		src := f.source(f.b2, nil)
		r := request(a.Grants[0])
		lookup := task.ClaimRequest{Authority: task.Authority{Session: r.Session}, RequestID: r.RequestID, LookupOnly: true}
		for _, req := range []task.ClaimRequest{lookup, r} {
			got, err := src.Claim(ctx, req)
			check(t, err)
			if got.Decision != task.NotApplied {
				t.Fatal("late request acquired work")
			}
		}
		r = request(a.Grants[0])
		r.ValidUntil = time.Now().Add(60 * time.Millisecond)
		decide := task.BindClaim(r, time.Second)
		r.Decide = func(facts task.DispatchFacts) (task.DispatchPlan, error) {
			p, err := decide(facts)
			time.Sleep(80 * time.Millisecond)
			return p, err
		}
		if got, err := src.Claim(ctx, r); err == nil || got.Execution != nil {
			t.Fatal("expired grant crossed commit")
		}
		x := *tasktest.ClaimReplay(t, ctx, src, request(a.Grants[0])).Execution
		tasktest.CommitReplay(t, ctx, src, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("16")})
		f.assertResult(4, 1, 0)
	})
}
