package integration

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/controlhttp"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// 测试专用身份通道，仅在回环 HTTPS 服务器上绑定模拟云返回的实例。
type instanceTransport struct {
	http.RoundTripper
	id string
}

func (tr instanceTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	req := r.Clone(r.Context())
	req.Header.Set("X-Test-Instance", tr.id)
	return tr.RoundTripper.RoundTrip(req)
}
func simulated(id string) protocol.InstanceID {
	return protocol.InstanceID{Provider: "fake", Account: "test", Region: "local", ID: id}
}

type processConfig struct {
	Schema, URL string
	Cert        []byte
	IDs         []string
}
type timings struct {
	Source                         protocol.Source
	Calls                          map[string][]time.Duration
	Failures                       map[string]int
	Committed, Parallel, Conflicts int
	Revoked, Fallback, Protected   int
}
type measuredSource struct {
	tableworker.Source
	mu         sync.Mutex
	draining   bool
	generation uint64
	timings
}

func (s *measuredSource) record(op string, start time.Time, err error, reason task.DispatchReason) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Calls[op] = append(s.Calls[op], time.Since(start))
	if err != nil {
		kind := "other"
		var state interface{ SQLState() string }
		switch {
		case errors.Is(err, protocol.ErrRegisterRequired):
			kind = "register_required"
		case errors.Is(err, protocol.ErrUnavailable):
			kind = "unavailable"
		case reason == task.GrantInvalid:
			kind = "grant_invalid"
		case errors.Is(err, context.Canceled):
			kind = "canceled"
		case errors.Is(err, context.DeadlineExceeded):
			kind = "timeout"
		case errors.As(err, &state):
			kind = state.SQLState()
		}
		if s.draining {
			op = "drain/" + op
		}
		s.Failures[op+"/"+kind]++
	}
}
func (s *measuredSource) Claim(ctx context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	start := time.Now()
	var st pgqueue.ClaimStats
	v, err := s.Source.Claim(pgqueue.MeasureClaim(ctx, &st), r)
	elapsed := time.Since(start)
	s.mu.Lock()
	if recovery.enabled {
		s.recoveryClaim(start, elapsed, r, v, err, st)
	}
	if !r.LookupOnly {
		addStages(s.Calls, st)
		if v.Decision == task.Applied && err == nil && v.Execution != nil {
			s.Calls["claimed"] = append(s.Calls["claimed"], elapsed)
			s.Calls["claimed/wait"] = append(s.Calls["claimed/wait"], st.Wait)
			s.Calls["claimed/outside-wait"] = append(s.Calls["claimed/outside-wait"], elapsed-st.Wait)
		}
		if st.Parallel {
			s.Parallel++
		}
		if st.Revoked {
			s.Revoked++
		}
		if st.Fallback != "" {
			s.Fallback++
		}
		if st.Protected > 0 {
			s.Protected++
		}
		s.Conflicts += st.Conflicts
	}
	s.mu.Unlock()
	op := "claim"
	if r.LookupOnly {
		op = "lookup"
	}
	s.record(op, start, err, v.Reason)
	return v, err
}
func (s *measuredSource) ReportProgress(ctx context.Context, x task.Execution, p task.Progress) error {
	start := time.Now()
	err := s.Source.ReportProgress(ctx, x, p)
	s.record("progress", start, err, "")
	return err
}
func (s *measuredSource) Renew(ctx context.Context, r task.Renewal) (task.Execution, task.Decision, error) {
	start := time.Now()
	x, d, err := s.Source.Renew(ctx, r)
	s.record("renew", start, err, "")
	s.mu.Lock()
	key := "renew/" + string(d)
	s.Calls[key] = append(s.Calls[key], time.Since(start))
	s.mu.Unlock()
	return x, d, err
}
func (s *measuredSource) ResolveCommit(ctx context.Context, id task.ExecutionID) (task.Decision, error) {
	start := time.Now()
	d, err := s.Source.ResolveCommit(ctx, id)
	s.record("resolve", start, err, "")
	s.mu.Lock()
	defer s.mu.Unlock()
	key := "resolve/" + string(d)
	s.Calls[key] = append(s.Calls[key], time.Since(start))
	if d == task.Applied {
		s.Committed++
		if recovery.enabled {
			recoveryAdd(time.Now().Unix(), recoveryBin{Committed: 1})
		}
	}
	return d, err
}

func (s *measuredSource) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	start := time.Now()
	d, err := s.Source.Commit(ctx, c)
	s.record("commit", start, err, "")
	s.mu.Lock()
	defer s.mu.Unlock()
	key := "commit/" + string(d)
	s.Calls[key] = append(s.Calls[key], time.Since(start))
	if d == task.Applied {
		s.Committed++
		if recovery.enabled {
			recoveryAdd(time.Now().Unix(), recoveryBin{Committed: 1})
		}
	}
	return d, err
}

func (f *fixture) loadQuery() {
	f.table.UniqueCandidates = os.Getenv("YOMI_SPOT_LOAD_STRICT") != "1"
	f.table.ParallelClaims = f.table.UniqueCandidates && os.Getenv("YOMI_SPOT_LOAD_SERIAL") != "1"
	f.table.SingleRowFinish = f.table.ParallelClaims && os.Getenv("YOMI_SPOT_LOAD_SSI") != "1"
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,eligible FROM " + f.name + " WHERE NOT done"}, nil
	}
}

// 子进程只借用临时测试库，控制端使用父进程创建的 HTTPS 端点。
func TestWorkerProcessChild(t *testing.T) {
	arg := os.Getenv("YOMI_SPOT_CHILD_CONFIG")
	if arg == "" {
		return
	}
	var c processConfig
	check(t, json.Unmarshal([]byte(arg), &c))
	db := connect(t)
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(12)
	b := pgqueue.Binding{DB: db, Schema: c.Schema, LeaseDuration: 4 * time.Second}
	cert, err := x509.ParseCertificate(c.Cert)
	check(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, MaxIdleConnsPerHost: len(c.IDs)}
	defer transport.CloseIdleConnections()
	ctl, err := controlhttp.NewClient(c.URL, &http.Client{Transport: transport})
	check(t, err)
	table, err := pgqueue.SingleTable(t.Context(), b, pool, route.Queue, def.Type)
	check(t, err)
	f := fixture{name: c.Schema + ".orders", table: table}
	f.loadQuery()
	f.bindOrders()
	profile := processProfile(t)
	var group sync.WaitGroup
	var runners []worker.Worker
	var sources []*measuredSource
	for _, id := range c.IDs {
		src, err := tableworker.OpenSingle(t.Context(), b, f.table, f.mapping, func(ctx context.Context, n int) (int, error) {
			x, _ := worker.ExecutionFrom(ctx)
			x.TryReport(ctx, task.Progress{Stage: "work", Total: 2, Completed: 1})
			select {
			case <-time.After(profile.work(n)):
				return n, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		})
		check(t, err)
		m := &measuredSource{Source: src, timings: timings{Failures: map[string]int{}, Calls: make(map[string][]time.Duration)}}
		sources = append(sources, m)
		w := worker.New()
		runners = append(runners, w)
		cfg := worker.Config{Pool: pool, Source: protocol.Resident, ResidentID: id, Timing: worker.Timing{HeartbeatInterval: 500 * time.Millisecond, RenewBefore: 2 * time.Second}}
		binding := worker.Bindings{Config: cfg, Control: ctl, Tasks: m}
		if !strings.HasPrefix(id, "w-") {
			binding.Config.Source, binding.Config.ResidentID = protocol.Spot, ""
			binding.Guest = testkit.Guest{ID: simulated(id)}
			binding.Control, err = controlhttp.NewClient(c.URL, &http.Client{Transport: instanceTransport{transport, id}})
			check(t, err)
		}
		m.timings.Source = binding.Config.Source
		binding.Control = &measuredControl{Control: binding.Control, source: m}
		group.Go(func() {
			if err := w.Run(t.Context(), binding); err != nil {
				t.Error(id, err)
			}
		})
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
	load := db.Stats()
	fmt.Println("load_pool", load.WaitCount, load.WaitDuration.Nanoseconds(), load.InUse)
	for _, src := range sources {
		src.mu.Lock()
		src.draining = true
		src.mu.Unlock()
	}
	grace, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for _, w := range runners {
		group.Go(func() {
			if err := w.Shutdown(grace); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	recoveryDump(t)
	stats := db.Stats()
	fmt.Println("pool_stats", stats.MaxOpenConnections, stats.WaitCount, stats.WaitDuration.Nanoseconds(), stats.InUse)
	for _, m := range sources {
		data, err := json.Marshal(m.timings)
		check(t, err)
		fmt.Println("worker_stats", string(data))
	}
}

// 仅阻断隔离测试库中这一代控制器的续租，保留原截止时间和 Worker 的任务租约。
// 下一代必须等原租约自然到期后才能取得控制权。
func blockRenewal(t *testing.T, f *fixture) (int64, time.Time) {
	t.Helper()
	s := f.state.Schema
	tx, err := f.state.DB.BeginTx(f.ctx, nil)
	check(t, err)
	defer tx.Rollback()
	var epoch int64
	var until time.Time
	check(t, tx.QueryRow("SELECT epoch,expires_at FROM "+s+".pools WHERE namespace=$1 AND pool=$2 FOR UPDATE", pool.Namespace, pool.Name).Scan(&epoch, &until))
	_, err = tx.Exec("CREATE FUNCTION " + s + ".block_renewal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$")
	check(t, err)
	_, err = tx.Exec(fmt.Sprintf(`CREATE TRIGGER block_renewal BEFORE UPDATE OF expires_at ON %[1]s.pools
 FOR EACH ROW WHEN (OLD.epoch=%[2]d AND NEW.epoch=OLD.epoch AND NEW.expires_at>OLD.expires_at)
 EXECUTE FUNCTION %[1]s.block_renewal()`, s, epoch))
	check(t, err)
	check(t, tx.Commit())
	return epoch, until
}

// YOMI_SPOT_PROCESS_LOAD=100000/3/4/100/5m 表示行数/进程数/每进程会话数/就绪百分比/时间。
func TestWorkerProcessLoad(t *testing.T) {
	spec := os.Getenv("YOMI_SPOT_PROCESS_LOAD")
	if spec == "" {
		spec = "1000/2/1/100/3s"
	}
	var n, procs, each, pct int
	var interval string
	_, err := fmt.Sscanf(spec, "%d/%d/%d/%d/%s", &n, &procs, &each, &pct, &interval)
	check(t, err)
	duration, err := time.ParseDuration(interval)
	check(t, err)
	if n < 100 || n%100 != 0 || procs < 2 || each <= 0 || pct < 0 || pct > 100 || duration <= 0 {
		t.Fatal("invalid process load")
	}
	profile := processProfile(t)
	if profile != "" {
		t.Logf("profile=%s", profile)
	}
	f := setup(t, true)
	f.loadQuery()
	f.scheduler()
	db := f.b.DB
	_, err = db.Exec("INSERT INTO "+f.name+"(id,n,eligible) SELECT i::text,i,(i-1)%100<$2 FROM generate_series(1,$1::int)i", n, pct)
	check(t, err)
	_, err = db.Exec("CREATE INDEX ON " + f.name + "(id COLLATE \"C\") WHERE eligible AND NOT done; ANALYZE " + f.name)
	check(t, err)
	cfg := pghost.Config{Engine: engine.Config{ControllerID: "process", Timing: engine.Timing{ReconcileInterval: time.Second}}, Queue: f.b, State: f.state}
	residents := procs * each
	dynamic := os.Getenv("YOMI_SPOT_DYNAMIC_RESIDENTS")
	var cloud testkit.Cloud
	if dynamic != "" {
		_, err = fmt.Sscanf(dynamic, "%d", &residents)
		check(t, err)
		if residents < 0 || residents >= procs*each || n/100*pct < procs*each {
			t.Fatal("invalid dynamic load")
		}
		spots := procs*each - residents
		cfg.Pool.Spot = &engine.SpotConfig{Scaling: engine.ScalingPolicy{MaxSpotNodes: spots, Limits: engine.ScalingLimits{MaxCreatePerStep: 24, MaxPurchasesPerHour: spots}, Windows: engine.ScalingWindows{RequiredSamples: 1}}}
		if profile != "" {
			// 分档实验一次准备模拟节点。注册和放行仍走真实控制器。
			cfg.Pool.Spot.Scaling.Limits.MaxCreatePerStep = spots
		}
		cfg.Providers = []engine.ProviderBinding{{Profile: provider.Profile{Scope: provider.Scope{Provider: "fake", Account: "test", Region: "local"}, Candidates: []provider.Candidate{{Key: "cpu", Slots: 1, Zone: "test", MachineType: "test", Bid: provider.Bid{Mode: provider.PlatformDefault}}}}, Provider: &cloud}}
		cfg.Pool.Claims.ResidentResponseTimeout = 8 * time.Second
		cfg.Engine.Timing.ReconcileInterval = 2 * time.Second
	} else {
		cfg.Pool.StartPaused = true
	}
	var ids []string
	for i := 0; i < residents; i++ {
		id := fmt.Sprintf("w-%d", i)
		ids = append(ids, id)
		cfg.Pool.Residents = append(cfg.Pool.Residents, engine.Resident{ID: id, Principal: "test", Capacity: protocol.Capacity{Slots: 1}})
	}
	seedProcessHistory(t, f, ids, dynamic)
	opening := time.Now()
	ctrl, err := pghost.StartMapped(f.ctx, cfg, f.table, pgqueue.Mapping[int, int]{Definition: def})
	check(t, err)
	t.Logf("controller start=%v", time.Since(opening))
	defer func() { _ = ctrl.Close() }()
	if dynamic != "" {
		warming := time.Now()
		for {
			v, err := ctrl.Inspect(f.ctx, pool)
			check(t, err)
			if len(v.Nodes) == procs*each-residents {
				if v.Capacity.PurchasesLastHour != len(v.Nodes) || v.Capacity.UnconfirmedCreates != 0 {
					t.Fatalf("unconfirmed purchases %+v", v.Capacity)
				}
				for _, node := range v.Nodes {
					if node.Instance == nil || *node.Instance != simulated(node.Instance.ID) {
						t.Fatalf("unconfirmed node %+v", node)
					}
					ids = append(ids, node.Instance.ID)
				}
				break
			}
			if time.Since(warming) > 3*time.Minute {
				t.Fatalf("cold start nodes=%d blockers=%v", len(v.Nodes), v.Blockers)
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Logf("cold start nodes=%d elapsed=%v", cloud.Creates.Load(), time.Since(warming))
		check(t, ctrl.SetMaintenance(f.ctx, pool, true))
	}
	var handler atomic.Value
	publish := func() {
		handler.Store(controlhttp.Handler(ctrl, func(r *http.Request) (protocol.Identity, error) {
			i := protocol.Identity{Principal: "test"}
			if id := r.Header.Get("X-Test-Instance"); id != "" {
				instance := simulated(id)
				i.Instance = &instance
			}
			return i, nil
		}))
	}
	publish()
	var controlMu sync.Mutex
	controlTimes := map[string][]time.Duration{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		handler.Load().(http.Handler).ServeHTTP(w, r)
		controlMu.Lock()
		controlTimes[r.URL.Path] = append(controlTimes[r.URL.Path], time.Since(start))
		controlMu.Unlock()
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(f.ctx, duration+120*time.Second)
	defer cancel()
	var pipes []io.WriteCloser
	logs := make([]bytes.Buffer, procs)
	var processes sync.WaitGroup
	defer func() { cancel(); processes.Wait() }()
	// 仅改变身份到进程的分布。默认仍将全部常驻身份放在队首。
	if os.Getenv("YOMI_SPOT_LOAD_STRIPE") == "1" {
		original := slices.Clone(ids)
		for i, id := range original {
			ids[(i%procs)*each+i/procs] = id
		}
	}
	for i := 0; i < procs; i++ {
		data, err := json.Marshal(processConfig{Schema: f.b.Schema, URL: srv.URL, Cert: srv.Certificate().Raw, IDs: ids[i*each : (i+1)*each]})
		check(t, err)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkerProcessChild$")
		cmd.Env = append(os.Environ(), "YOMI_SPOT_CHILD_CONFIG="+string(data))
		cmd.Stdout, cmd.Stderr = &logs[i], &logs[i]
		p, err := cmd.StdinPipe()
		check(t, err)
		pipes = append(pipes, p)
		check(t, cmd.Start())
		processes.Go(func() {
			if err := cmd.Wait(); err != nil {
				t.Errorf("child %d: %v %.500s", i, err, logs[i].String())
			}
		})
	}
	registered := time.Now()
	wait := 9 * time.Second
	if dynamic != "" {
		wait = time.Minute
	}
	if arg := os.Getenv("YOMI_SPOT_REGISTER_TIMEOUT"); arg != "" {
		wait, err = time.ParseDuration(arg)
		check(t, err)
		if wait <= 0 || wait > time.Minute {
			t.Fatal("invalid registration timeout")
		}
	}
	sessions, paused := 0, 0
	for {
		v, err := ctrl.Inspect(ctx, pool)
		check(t, err)
		sessions, paused = 0, 0
		for _, w := range v.Workers {
			if w.Session != nil {
				sessions++
				if w.Applied.ClaimsStopped {
					paused++
				}
			}
		}
		if paused == len(ids) {
			break
		}
		if time.Since(registered) >= wait {
			t.Fatalf("registration timeout after %s sessions=%d paused=%d configured=%d", wait, sessions, paused, len(ids))
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Logf("registered=%d paused=%d elapsed=%v", sessions, paused, time.Since(registered))
	before := processSQLStats(t, db)
	check(t, ctrl.SetMaintenance(ctx, pool, false))
	start := time.Now()
	// 只检查最终对账会漏掉授权失效后整池停摆。逐窗口检查持续有积压时的真实写回。
	until := time.NewTimer(duration)
	defer until.Stop()
	window := time.NewTicker(30 * time.Second)
	defer window.Stop()
	previous := 0
	var steady <-chan time.Time
	var warmDone int
	var warmAt time.Time
	if profile != "" && duration >= 30*time.Second {
		steady = time.After(15 * time.Second)
	}
	var restart <-chan time.Time
	fault := os.Getenv("YOMI_SPOT_RESTART")
	if fault != "" && fault != "0" {
		if dynamic == "" || duration < 30*time.Second || fault != "1" && fault != "lease" || fault == "lease" && duration < 90*time.Second {
			t.Fatal("restart requires dynamic load, 1 for >=30s or lease for >=90s")
		}
		restart = time.After(duration / 2)
	}
	anchor := start.Add(duration / 2)
	bins := make(map[int64]recoveryBin)
	states := make(map[int64]recoverySample)
	var probe <-chan time.Time
	if recovery.enabled {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		probe = ticker.C
	}
	var beforeRestart int
	var blockedEpoch int64
	var leaseUntil time.Time
running:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-probe:
			now := time.Now()
			if delta := now.Sub(anchor); delta >= -6*time.Second && delta <= 40*time.Second {
				states[now.Unix()] = recoveryProbe(t, ctx, db, f.b.Schema)
			}
		case <-steady:
			warmAt = time.Now()
			check(t, db.QueryRowContext(ctx, "SELECT count(*) FROM "+f.name+" WHERE done").Scan(&warmDone))
		case <-restart:
			check(t, db.QueryRowContext(ctx, "SELECT count(*) FROM "+f.name+" WHERE done").Scan(&beforeRestart))
			if beforeRestart == 0 || beforeRestart >= n/100*pct {
				t.Fatal("restart without live workload")
			}
			if fault == "lease" {
				blockedEpoch, leaseUntil = blockRenewal(t, f)
				t.Logf("blocked renewal after %d commits, epoch=%d remaining=%s", beforeRestart, blockedEpoch, time.Until(leaseUntil))
				continue
			}
			cut := time.Now()
			anchor = cut
			check(t, ctrl.Close())
			cfg.Engine.ControllerID = "replacement"
			next, err := pghost.StartMapped(f.ctx, cfg, f.table, pgqueue.Mapping[int, int]{Definition: def})
			check(t, err)
			ctrl = next
			publish()
			t.Logf("restarted after %d commits, control outage=%s", beforeRestart, time.Since(cut))
		case <-until.C:
			if !warmAt.IsZero() {
				end := time.Now()
				var completed int
				check(t, db.QueryRowContext(ctx, "SELECT count(*) FROM "+f.name+" WHERE done").Scan(&completed))
				t.Logf("steady from=%d to=%d seconds=%.4f per_s=%.3f", warmDone, completed, end.Sub(warmAt).Seconds(), float64(completed-warmDone)/end.Sub(warmAt).Seconds())
			}
			break running
		case <-window.C:
			var done int
			check(t, db.QueryRowContext(ctx, "SELECT count(*) FROM "+f.name+" WHERE done").Scan(&done))
			t.Logf("window elapsed=%v done=%d delta=%d", time.Since(start).Round(time.Second), done, done-previous)
			if done == previous && done < n/100*pct {
				t.Error("backlog without progress for 30s")
			}
			previous = done
		}
	}
	drain := time.Now()
	for _, p := range pipes {
		check(t, p.Close())
	}
	processes.Wait()
	elapsed := time.Since(start)
	t.Logf("drain=%v", time.Since(drain))
	if before != nil {
		processSQLStats(t, db).logDelta(t, before)
	}
	var epoch, revision int64
	check(t, db.QueryRow("SELECT epoch,revision FROM "+f.state.Schema+".pools WHERE namespace=$1 AND pool=$2", pool.Namespace, pool.Name).Scan(&epoch, &revision))
	t.Logf("controller epoch=%d revision=%d", epoch, revision)
	var samples, active, confirmed, parallel, conflicts int
	var revoked, fallback, protected int
	var pools, maxConnections int
	var waits, waitNS int64
	var distribution []int
	failures := map[string]int{}
	calls := map[string][]time.Duration{}
	for i := range logs {
		bySource := make(map[protocol.Source]*claimCohort)
		for _, line := range strings.Split(logs[i].String(), "\n") {
			if data, ok := strings.CutPrefix(line, "recovery_bins "); ok {
				var child map[int64]recoveryBin
				check(t, json.Unmarshal([]byte(data), &child))
				for sec, b := range child {
					mergeRecovery(bins, sec, b)
				}
			}
			if data, ok := strings.CutPrefix(line, "load_pool "); ok {
				var count, ns, used int64
				_, err := fmt.Sscan(data, &count, &ns, &used)
				check(t, err)
				t.Logf("before drain child=%d waits=%d total_ms=%.3f in_use=%d", i, count, float64(ns)/1e6, used)
			}
			if data, ok := strings.CutPrefix(line, "pool_stats "); ok {
				var connections, inUse int
				var count, ns int64
				_, err := fmt.Sscan(data, &connections, &count, &ns, &inUse)
				check(t, err)
				t.Logf("drained child=%d in_use=%d waits=%d cumulative=%v", i, inUse, count, time.Duration(ns))
				if inUse != 0 {
					t.Errorf("child %d connections in use after drain %d", i, inUse)
				}
				pools++
				maxConnections += connections
				waits += count
				waitNS += ns
			}
			if data, ok := strings.CutPrefix(line, "worker_stats "); ok {
				var st timings
				check(t, json.Unmarshal([]byte(data), &st))
				if bySource[st.Source] == nil {
					bySource[st.Source] = &claimCohort{}
				}
				bySource[st.Source].add(st)
				samples++
				if st.Committed > 0 {
					active++
				}
				for k, n := range st.Failures {
					failures[k] += n
				}
				distribution = append(distribution, st.Committed)
				confirmed += st.Committed
				parallel += st.Parallel
				conflicts += st.Conflicts
				revoked += st.Revoked
				fallback += st.Fallback
				protected += st.Protected
				for op, d := range st.Calls {
					calls[op] = append(calls[op], d...)
				}
			}
		}
		for source, c := range bySource {
			c.log(t, i, source)
		}
	}
	logRecovery(t, anchor, bins, states)
	controlMu.Lock()
	for op, d := range controlTimes {
		calls[op] = slices.Clone(d)
	}
	controlMu.Unlock()
	if len(calls["/register"]) < len(ids) || len(calls["/heartbeat"]) < len(ids) || len(calls["/leave"]) < len(ids) {
		t.Fatal("incomplete worker lifecycle")
	}
	if pools != procs {
		t.Fatal("missing connection statistics")
	}
	t.Logf("worker pools=%d total limit=%d waits=%d cumulative wait=%v", pools, maxConnections, waits, time.Duration(waitNS))
	t.Logf("parallel=%d conflicts=%d revoked=%d fallback=%d protected=%d", parallel, conflicts, revoked, fallback, protected)
	slices.Sort(distribution)
	if n := len(distribution); n > 0 {
		t.Logf("per-worker commits min=%d p50=%d max=%d", distribution[0], distribution[n/2], distribution[n-1])
	}
	for op, d := range calls {
		slices.Sort(d)
		t.Logf("%s n=%d p50=%v p95=%v p99=%v max=%v", op, len(d), d[(len(d)-1)/2], d[(len(d)*95-1)/100], d[(len(d)*99-1)/100], d[len(d)-1])
	}
	logProcessTail(t, calls)
	var done, bad, unique, live, submitted, lost int
	check(t, db.QueryRow("SELECT count(*) FILTER(WHERE done),count(*) FILTER(WHERE done AND (NOT eligible OR writes<>1 OR answer IS DISTINCT FROM n) OR NOT done AND writes<>0),count(DISTINCT attempt) FROM "+f.name).Scan(&done, &bad, &unique))
	check(t, db.QueryRow("SELECT count(*) FILTER(WHERE active),count(*) FILTER(WHERE data#>>'{End,Reason}'='submitted'),count(*) FILTER(WHERE data#>>'{End,Reason}'='lost') FROM "+f.b.Schema+".attempts").Scan(&live, &submitted, &lost))
	t.Logf("load=%s elapsed=%v sessions=%d active=%d calls_with_error=%v lost=%d confirmed=%d done=%d rate=%.2f/s distinct=%d live=%d invalid=%d submitted=%d", spec, elapsed, samples, active, failures, lost, confirmed, done, float64(done)/elapsed.Seconds(), unique, live, bad, submitted)
	if dynamic != "" {
		if f.table.ParallelClaims && (parallel == 0 || residents > 0 && protected == 0) || int(cloud.Creates.Load()) != len(ids)-residents {
			t.Fatal("dynamic path / purchase mismatch")
		}
		v, err := ctrl.Inspect(ctx, pool)
		check(t, err)
		if v.Capacity.PurchasesLastHour != len(ids)-residents || v.Capacity.AllocatedSpotNodes != len(ids)-residents {
			t.Fatal("unexpected inventory after drain", v.Capacity)
		}
		if beforeRestart > 0 && (done <= beforeRestart || len(calls["/register"]) < 2*len(ids)) {
			t.Fatal("incomplete recovery")
		}
		if fault == "lease" {
			var epoch int64
			var expired bool
			check(t, f.state.DB.QueryRow("SELECT epoch,clock_timestamp()>=$3 FROM "+f.state.Schema+".pools WHERE namespace=$1 AND pool=$2", pool.Namespace, pool.Name, leaseUntil).Scan(&epoch, &expired))
			if !expired || epoch != blockedEpoch+1 {
				t.Fatal("expected one new epoch after expiration", epoch, expired)
			}
			t.Logf("reacquired controller epoch=%d", epoch)
		}
		var workers, spot, resident int
		check(t, db.QueryRow("SELECT count(DISTINCT data#>>'{Execution,ID,Session,Worker,ID}'),count(*) FILTER(WHERE data#>>'{Execution,ID,Session,Worker,Source}'=$1),count(*) FILTER(WHERE data#>>'{Execution,ID,Session,Worker,Source}'=$2) FROM "+f.b.Schema+".attempts WHERE data#>>'{End,Reason}'='submitted'", protocol.Spot, protocol.Resident).Scan(&workers, &spot, &resident))
		if beforeRestart > 0 {
			var recovered, nextCommits int
			check(t, db.QueryRow("SELECT count(DISTINCT data#>>'{Execution,ID,Session,Worker,ID}'),count(*) FROM "+f.b.Schema+".attempts WHERE data#>>'{End,Reason}'='submitted' AND (data#>>'{Execution,ID,Session,Generation}')::int>1").Scan(&recovered, &nextCommits))
			t.Logf("recovered submitters=%d commits since fault injection=%d new generation commits=%d", recovered, done-beforeRestart, nextCommits)
			if recovered != len(ids) {
				t.Fatal("not all workers committed under new authority")
			}
		}
		t.Logf("dynamic workers=%d spot=%d resident=%d", workers, spot, resident)
		if workers != len(ids) || spot == 0 || residents > 0 && resident == 0 || spot+resident != done {
			t.Fatal("missing dynamic results")
		}
	}
	f.checkLoadLedger()
	demand, err := f.q.Demand.Sample(ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "drained"})
	check(t, err)
	var left int64
	for _, group := range demand.Groups {
		left += group.Ready
		if group.InFlight != 0 {
			t.Fatal("still busy", group)
		}
	}
	if left != int64(n/100*pct-done) {
		t.Fatal("remaining", left, done)
	}
	if samples != len(ids) || live != 0 || lost != 0 || submitted != done || bad != 0 || unique != done || confirmed != done || n/100*pct >= len(ids) && (active != len(ids) || len(calls["progress"]) == 0) || len(calls["claim"]) == 0 {
		t.Fatal("process load mismatch")
	}
	if duration >= 10*time.Second && pct > 0 && len(calls["renew"]) == 0 {
		t.Fatal("no long job renewed")
	}
}
