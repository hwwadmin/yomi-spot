package integration

import (
	"context"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 聚合必须在整个结果上验证约束，包括不可领的尾行。
func TestSingleRouteRejectsInvalidTail(t *testing.T) {
	f := setup(t, true)
	for _, tail := range []string{
		"SELECT '1'::text,'v'::text,false,1",
		"SELECT '601'::text,''::text,false,1",
		"SELECT '601'::text,'v'::text,false,0",
		"SELECT '601'::text,'v'::text,NULL::bool,1",
	} {
		f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
			return pgqueue.CandidateQuery{SQL: "SELECT n::text task_id,'v'::text AS version,true AS eligible,1 AS weight FROM generate_series(1,600)n UNION ALL " + tail}, nil
		}
		f.table.UniqueCandidates = true
		f.scheduler()
		if err := pgqueue.Preflight(f.ctx, f.b, f.table); err == nil {
			t.Fatal("preflight accepted invalid tail", tail)
		}
		if _, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "bad"}); err == nil {
			t.Fatal("bad row accepted", tail)
		}
	}
}

func TestCandidateProjectionRefresh(t *testing.T) {
	f := setup(t, true)
	f.submit(1)
	f.submit(2)
	query := "SELECT id task_id,version::text FROM " + f.name + " WHERE n>$1"
	minimum := 0
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: query, Args: []any{minimum}}, nil
	}
	f.scheduler()
	sample := func() (task.Demand, error) {
		return f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "refresh"})
	}
	if d, err := sample(); err != nil || len(d.Groups) != 1 || d.Groups[0].Ready != 2 {
		t.Fatal(d, err)
	}
	minimum = 1
	if d, err := sample(); err != nil || len(d.Groups) != 1 || d.Groups[0].Ready != 1 {
		t.Fatal(d, err)
	}
	query = "SELECT id task_id,version::text,false AS eligible FROM " + f.name + " WHERE n>$1"
	if d, err := sample(); err != nil || len(d.Groups) != 0 {
		t.Fatal(d, err)
	}
	query = "SELECT id task_id,version FROM " + f.name + " WHERE n>$1"
	if _, err := sample(); err == nil {
		t.Fatal("invalid version accepted")
	}
}

func TestSingleRouteReservedOffset(t *testing.T) {
	for _, bounded := range []bool{false, true} {
		f := setup(t, true)
		f.table.UniqueCandidates = bounded
		_, err := f.b.DB.Exec("INSERT INTO " + f.name + "(id,n,eligible) SELECT i::text,i,i%10=0 FROM generate_series(1,10000)i")
		check(t, err)
		f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
			return pgqueue.CandidateQuery{SQL: "SELECT id task_id,version::text,n priority,eligible FROM " + f.name + " WHERE n>$1", Args: []any{1}}, nil
		}
		f.scheduler()
		a := f.allocation(1, 2, f.session("local", protocol.Resident), f.session("cloud", protocol.Spot))
		f.install(a)
		check(t, pgqueue.Preflight(f.ctx, f.b, f.table))
		sources := []pgqueue.TableSource{f.source(f.b, nil), f.source(f.b2, nil)}
		for _, tc := range []struct {
			idx int
			id  string
		}{{1, "9980"}, {0, "10000"}, {0, "9990"}, {1, "9970"}} {
			x, err := sources[tc.idx].Claim(f.ctx, request(a.Grants[tc.idx]))
			check(t, err)
			if x.Execution == nil || x.Execution.ID.TaskID != tc.id {
				t.Fatal(tc, x)
			}
		}
		m, err := pgqueue.OpenTableManager(f.ctx, f.b, f.routing.Queue)
		check(t, err)
		var before int64
		for _, id := range []string{"9990", "10000"} {
			page, err := m.RunningByWorker(f.ctx, []protocol.WorkerID{a.Grants[0].Session.Worker}, before, 1)
			check(t, err)
			if len(page) != 1 || page[0].ID.TaskID != id {
				t.Fatal(page)
			}
			before = page[0].Sequence
		}
		var n int
		check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+m.RuntimeView()+" WHERE status='running'").Scan(&n))
		if n != 4 {
			t.Fatal(n)
		}
	}
}

func TestMaintenanceSkipsOnlyDeadlineFreeCandidates(t *testing.T) {
	f := setup(t, true)
	f.submit(3)
	// 若维护执行全量查询，这个表达式会失败。列元数据查询仍应成功。
	query := "SELECT id task_id,version::text,1/(n-n) AS priority FROM " + f.name
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: query}, nil
	}
	f.scheduler()
	for range 2 {
		_, err := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
		check(t, err)
	}
	if _, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "invalid"}); err == nil {
		t.Fatal("sample skipped validation")
	}
	query = "SELECT id task_id,version::text,now()-interval '1 hour' AS deadline FROM " + f.name
	report, err := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
	check(t, err)
	if report.Expired != 1 {
		t.Fatal(report)
	}
}
