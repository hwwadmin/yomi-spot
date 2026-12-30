package integration

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// 两种池均由真实采样和调度器安装版本，不预先注入 Grant。
func TestDynamicAdmission(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		name := "spot"
		if mixed {
			name = "mixed"
		}
		t.Run(name, func(t *testing.T) {
			f := setup(t, true)
			f.table = f.table.WithParallelClaims()
			f.scheduler()
			e, _ := f.runController("dynamic")
			cloud := &testkit.Cloud{}
			f.mixed(e, cloud, mixed)
			var busy atomic.Int32
			h := func(ctx context.Context, n int) (int, error) {
				busy.Add(1)
				<-ctx.Done()
				return 0, ctx.Err()
			}
			for i := 1; i <= 24; i++ {
				f.submit(i)
			}
			count := 2
			if mixed {
				f.launch(e, nil, h, nil)
				count++
				f.until(e, "resident busy", func(v engine.PoolView) bool { return busy.Load() == 2 })
			}
			v := f.until(e, "cold expansion", func(v engine.PoolView) bool {
				return len(v.Nodes) == 2 && v.Nodes[0].Instance != nil && v.Nodes[1].Instance != nil
			})
			for _, n := range v.Nodes {
				f.launch(e, n.Instance, h, nil)
			}
			v = f.until(e, "all busy", func(v engine.PoolView) bool { return int(busy.Load()) == 2*count })
			if v.Capacity.PurchasesLastHour != 2 || v.Capacity.MaxSpotNodes != 2 || v.Capacity.AllocatedSpotNodes != 2 || v.Capacity.UnconfirmedCreates != 0 {
				t.Fatal(v.Capacity)
			}
			var lanes, quota, protected int
			check(t, f.b.DB.QueryRow("SELECT count(*),count(*) FILTER(WHERE allocation ? 'Protected'),(SELECT (allocation#>>'{RouteQuotas,0,Slots}')::int FROM "+f.b.Schema+".control) FROM "+f.b.Schema+".claim_lanes").Scan(&lanes, &protected, &quota))
			if lanes != count || quota != 4 || mixed && protected != count || !mixed && protected != 0 {
				t.Fatal(lanes, protected, quota)
			}
			check(t, e.SetClaimsPaused(f.ctx, pool, true))
			check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.b.Schema+".claim_lanes").Scan(&lanes))
			if lanes != 0 {
				t.Fatal("stale lanes", lanes)
			}
		})
	}
}

func TestProtectedLaneProgressAndLowBacklog(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	a := f.allocation(1, 1, f.session("resident", protocol.Resident), f.session("spot", protocol.Spot))
	a.RouteQuotas = []protocol.RouteUsage{{Route: route, Slots: 1}}
	a.Grants[1].Allowance.RouteQuotas = a.RouteQuotas
	review := func() task.AdmissionReceipt {
		req := task.AdmissionRequest{Allocation: a}
		req.Review = task.BindReview(req, time.Now().Add(time.Minute), time.Second)
		got, err := f.q.Admission.ApplyAdmission(f.ctx, req)
		check(t, err)
		return got
	}
	f.submit(1)
	f.submit(2)
	f.submit(3)
	orig := review()
	if len(orig.Reservations) != 1 || orig.Reservations[0].Sequence != 0 {
		t.Fatal(orig)
	}
	src := f.source(f.b2, nil)
	var st pgqueue.ClaimStats
	claim := func(req task.ClaimRequest) task.ClaimResult {
		r, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &st), req)
		check(t, err)
		return r
	}
	r := claim(request(a.Grants[1]))
	if r.Execution == nil || r.Execution.ID.TaskID != "T0002" || !st.Parallel || st.Protected != 1 {
		t.Fatal(r, st)
	}
	req := request(a.Grants[0])
	// 让常驻领取在提交时失败。队首、执行权、请求决定和停滞计数必须一起回滚。
	s := f.b.Schema
	_, err := f.b.DB.Exec("CREATE FUNCTION " + s + `.fail_head() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'injected resident claim rollback'; END; $$;
 CREATE CONSTRAINT TRIGGER fail_head AFTER INSERT ON ` + s + ".claims DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION " + s + ".fail_head()")
	check(t, err)
	if failed, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &st), req); err == nil || failed.Execution != nil || !st.Parallel {
		t.Fatal("failed resident claim", failed, st, err)
	}
	_, err = f.b.DB.Exec("DROP TRIGGER fail_head ON " + s + ".claims")
	check(t, err)
	if got := review(); len(got.Reservations) != 1 || got.Reservations[0].Sequence != 0 {
		t.Fatal("rolled-back claim advanced progress", got)
	}
	head := claim(req)
	if head.Execution == nil || head.Execution.ID.TaskID != "T0001" || !st.Parallel {
		t.Fatal(head, st)
	}
	if replay := claim(req); replay.Execution == nil || replay.Execution.ID != head.Execution.ID {
		t.Fatal("replay")
	}
	finish := func(r task.ClaimResult) {
		d, err := src.Commit(f.ctx, task.Completion{Execution: *r.Execution, Outcome: task.Succeeded, Output: []byte("1")})
		if err != nil || d != task.Applied {
			t.Fatal(d, err)
		}
	}
	finish(head)
	finish(r)
	for range 2 {
		got := review()
		if len(got.Reservations) != 1 || got.Reservations[0].Sequence != 1 {
			t.Fatal("claim progress lost or replay advanced", got)
		}
	}
	denied := claim(request(a.Grants[1]))
	if denied.Reason != task.ResidentReserved || denied.Execution != nil || st.Parallel || st.Fallback != "resident_prefix" {
		t.Fatal(denied, st)
	}
	head = claim(request(a.Grants[0]))
	if head.Execution == nil {
		t.Fatal(head)
	}
	f.submit(4)
	spill := claim(request(a.Grants[1]))
	if spill.Execution == nil || spill.Execution.ID.TaskID != "T0004" || st.Parallel {
		t.Fatal("busy resident blocked spillover", spill, st)
	}
	finish(spill)
	finish(head)
	if empty := claim(request(a.Grants[1])); empty.Reason != task.NoMatchingWork || !st.Parallel {
		t.Fatal(empty, st)
	}
}

func TestWithdrawnLookupRace(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	a := f.allocation(1, 1, f.session("old", protocol.Spot), f.session("other", protocol.Spot))
	f.install(a)
	f.submit(1)
	f.submit(2)
	src := f.source(f.b2, nil)
	first := request(a.Grants[0])
	r, err := src.Claim(f.ctx, first)
	check(t, err)
	if r.Execution == nil {
		t.Fatal(r)
	}
	f.install(f.allocation(2, 1))
	req := request(a.Grants[0])
	lookup := task.ClaimRequest{Authority: task.Authority{Session: req.Session}, RequestID: req.RequestID, LookupOnly: true}
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			var stats pgqueue.ClaimStats
			result, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &stats), lookup)
			if err != nil || result.Decision != task.NotApplied || !stats.Revoked || stats.Fallback != "" {
				t.Error(result, stats, err)
			}
		})
	}
	wg.Wait()
	late, err := src.Claim(f.ctx, req)
	if err != nil || late.Execution != nil || late.Decision != task.NotApplied {
		t.Fatal(late, err)
	}
	first.LookupOnly = true
	replay, err := src.Claim(f.ctx, first)
	if err != nil || replay.Execution == nil || replay.Execution.ID != r.Execution.ID {
		t.Fatal(replay, err)
	}
	f.checkLoadLedger()
}

func TestResultExpiryPreservesReceipt(t *testing.T) {
	f := setup(t, false)
	p, err := pgqueue.OpenProducer(f.ctx, pgqueue.ProducerConfig{Binding: f.b, Routing: f.routing, ResultRetention: time.Millisecond}, def)
	check(t, err)
	req := task.Request[int]{DedupKey: "result", Input: 3}
	ref, err := p.Submit(f.ctx, req)
	check(t, err)
	a := f.allocation(1, 1, f.session("r", protocol.Resident))
	f.install(a)
	src := f.source(f.b2, nil)
	c, err := src.Claim(f.ctx, request(a.Grants[0]))
	check(t, err)
	if c.Execution == nil {
		t.Fatal(c)
	}
	completion := task.Completion{Execution: *c.Execution, Outcome: task.Succeeded, Output: []byte("9")}
	d, err := src.Commit(f.ctx, completion)
	if err != nil || d != task.Applied {
		t.Fatal(d, err)
	}
	time.Sleep(10 * time.Millisecond)
	report, err := f.q.Maintenance.Maintain(f.ctx, f.routing.Queue, 1)
	check(t, err)
	if report.PrunedResults != 1 {
		t.Fatal(report)
	}
	var gone bool
	check(t, f.b.DB.QueryRow("SELECT output IS NULL FROM "+f.b.Schema+".jobs WHERE task_id=$1", ref.TaskID).Scan(&gone))
	got, err := p.Query(f.ctx, ref)
	if err != nil || !gone || got.ResultState != task.ResultExpired {
		t.Fatal(got, gone, err)
	}
	again, err := p.Submit(f.ctx, req)
	if err != nil || again != ref {
		t.Fatal(again, err)
	}
	if d, err := src.Commit(f.ctx, completion); err != nil || d != task.Applied {
		t.Fatal(d, err)
	}
	if d, err := src.ResolveCommit(f.ctx, c.Execution.ID); err != nil || d != task.Applied {
		t.Fatal(d, err)
	}
}

type interruptCloud struct {
	testkit.Cloud
	released atomic.Bool
}

func (c *interruptCloud) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	v, err := c.Cloud.Observe(ctx, ids)
	if c.released.Load() {
		for i := range v.Instances {
			v.Instances[i].State = provider.Released
		}
	}
	return v, err
}

type interruptGuest struct {
	testkit.Guest
	notice *atomic.Bool
}

func (g interruptGuest) Interruption(context.Context) (*protocol.Interruption, error) {
	if !g.notice.Load() {
		return nil, nil
	}
	return &protocol.Interruption{ObservedAt: time.Now(), Deadline: time.Now().Add(time.Minute)}, nil
}
func TestBatchPreemptionAndResidentTakeover(t *testing.T) {
	f := setup(t, true)
	f.table = f.table.WithParallelClaims()
	f.scheduler()
	e, _ := f.runController("interruption")
	cloud := &interruptCloud{}
	f.mixed(e, cloud, true)
	for i := 1; i <= 4; i++ {
		f.submit(i)
	}
	v := f.until(e, "two nodes", func(v engine.PoolView) bool {
		return len(v.Nodes) == 2 && v.Nodes[0].Instance != nil && v.Nodes[1].Instance != nil
	})
	check(t, e.SetScalingPaused(f.ctx, pool, true))
	var notice atomic.Bool
	var started atomic.Int32
	done := make(chan error, 2)
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	for _, n := range v.Nodes {
		src := f.source(f.b2, func(ctx context.Context, i int) (int, error) { started.Add(1); <-ctx.Done(); return 0, ctx.Err() })
		b := worker.Bindings{Config: worker.Config{Pool: pool, Source: protocol.Spot, Tuning: worker.Tuning{Slots: 2}, Timing: worker.Timing{HeartbeatInterval: 30 * time.Millisecond, InterruptionInterval: 10 * time.Millisecond}},
			Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "test", Instance: n.Instance}},
			Guest:   interruptGuest{testkit.Guest{ID: *n.Instance}, &notice}, Tasks: src}
		go func() { done <- worker.New().Run(ctx, b) }()
	}
	f.until(e, "four spot jobs", func(engine.PoolView) bool { return started.Load() == 4 })
	notice.Store(true)
	for range 2 {
		select {
		case err := <-done:
			if !errors.Is(err, worker.ErrInterrupted) {
				t.Fatal(err)
			}
		case <-time.After(8 * time.Second):
			t.Fatal("interruption not handled")
		}
	}
	v, err := e.Inspect(ctx, pool)
	check(t, err)
	if v.Capacity.AllocatedSpotNodes != 2 || v.Capacity.SpotReady != 0 {
		t.Fatal("released before evidence", v.Capacity)
	}
	cloud.released.Store(true)
	f.until(e, "release confirmed", func(v engine.PoolView) bool {
		return v.Capacity.AllocatedSpotNodes == 0 && v.Capacity.RecoveryPending == 0 && v.EndedNodes == 2
	})
	f.launch(e, nil, func(_ context.Context, i int) (int, error) { return i * i, nil }, nil)
	f.until(e, "resident takeover", func(v engine.PoolView) bool {
		var done int
		check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+f.name+" WHERE done").Scan(&done))
		return done == 4
	})
	for i := 1; i <= 4; i++ {
		f.assertResult(i, 1, 0)
	}
	var released, live int
	check(t, f.b.DB.QueryRow("SELECT count(*) FILTER(WHERE data#>>'{End,Reason}'='released'),count(*) FILTER(WHERE active) FROM "+f.b.Schema+".attempts").Scan(&released, &live))
	if released != 4 || live != 0 || cloud.Creates.Load() != 2 {
		t.Fatal(released, live, cloud.Creates.Load())
	}
	f.checkLoadLedger()
}
