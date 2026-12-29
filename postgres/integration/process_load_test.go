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
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/controlhttp"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type processConfig struct {
	Schema, URL string
	Cert        []byte
	IDs         []string
}
type timings struct {
	Calls                          map[string][]time.Duration
	Failures                       map[string]int
	Committed, Parallel, Conflicts int
}
type measuredSource struct {
	tableworker.Source
	mu       sync.Mutex
	draining bool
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
	s.mu.Lock()
	if !r.LookupOnly {
		addStages(s.Calls, st)
		if st.Parallel {
			s.Parallel++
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
	return x, d, err
}
func (s *measuredSource) ResolveCommit(ctx context.Context, id task.ExecutionID) (task.Decision, error) {
	start := time.Now()
	d, err := s.Source.ResolveCommit(ctx, id)
	s.record("resolve", start, err, "")
	if d == task.Applied {
		s.mu.Lock()
		s.Committed++
		s.mu.Unlock()
	}
	return d, err
}

func (s *measuredSource) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	start := time.Now()
	d, err := s.Source.Commit(ctx, c)
	s.record("commit", start, err, "")
	if d == task.Applied {
		s.mu.Lock()
		s.Committed++
		s.mu.Unlock()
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
	var group sync.WaitGroup
	var runners []worker.Worker
	var sources []*measuredSource
	for _, id := range c.IDs {
		src, err := tableworker.OpenSingle(t.Context(), b, f.table, f.mapping, func(ctx context.Context, n int) (int, error) {
			x, _ := worker.ExecutionFrom(ctx)
			x.TryReport(ctx, task.Progress{Stage: "work", Total: 2, Completed: 1})
			wait := 20 * time.Millisecond
			if n%20 == 1 {
				wait = 2300 * time.Millisecond
			}
			select {
			case <-time.After(wait):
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
		group.Go(func() {
			if err := w.Run(t.Context(), worker.Bindings{Config: cfg, Control: ctl, Tasks: m}); err != nil {
				t.Error(id, err)
			}
		})
	}
	_, _ = io.Copy(io.Discard, os.Stdin)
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
	for _, m := range sources {
		data, err := json.Marshal(m.timings)
		check(t, err)
		fmt.Println("worker_stats", string(data))
	}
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
	f := setup(t, true)
	f.loadQuery()
	db := f.b.DB
	_, err = db.Exec("INSERT INTO "+f.name+"(id,n,eligible) SELECT i::text,i,(i-1)%100<$2 FROM generate_series(1,$1::int)i", n, pct)
	check(t, err)
	_, err = db.Exec("CREATE INDEX ON " + f.name + "(id COLLATE \"C\") WHERE eligible AND NOT done; ANALYZE " + f.name)
	check(t, err)
	cfg := pghost.Config{Engine: engine.Config{ControllerID: "process", Timing: engine.Timing{ReconcileInterval: time.Second}}, Queue: f.b, State: f.state}
	cfg.Pool.StartPaused = true
	var ids []string
	for i := 0; i < procs*each; i++ {
		id := fmt.Sprintf("w-%d", i)
		ids = append(ids, id)
		cfg.Pool.Residents = append(cfg.Pool.Residents, engine.Resident{ID: id, Principal: "test", Capacity: protocol.Capacity{Slots: 1}})
	}
	ctrl, err := pghost.StartMapped(f.ctx, cfg, f.table, pgqueue.Mapping[int, int]{Definition: def})
	check(t, err)
	defer ctrl.Close()
	handler := controlhttp.Handler(ctrl, func(*http.Request) (protocol.Identity, error) { return protocol.Identity{Principal: "test"}, nil })
	var controlMu sync.Mutex
	controlTimes := map[string][]time.Duration{}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		handler.ServeHTTP(w, r)
		controlMu.Lock()
		controlTimes[r.URL.Path] = append(controlTimes[r.URL.Path], time.Since(start))
		controlMu.Unlock()
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(f.ctx, duration+60*time.Second)
	defer cancel()
	var pipes []io.WriteCloser
	logs := make([]bytes.Buffer, procs)
	var processes sync.WaitGroup
	defer func() { cancel(); processes.Wait() }()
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
	check(t, ctrl.SetMaintenance(ctx, pool, false))
	start := time.Now()
	// 只检查最终对账会漏掉授权失效后整池停摆。逐窗口检查持续有积压时的真实写回。
	until := time.NewTimer(duration)
	defer until.Stop()
	window := time.NewTicker(30 * time.Second)
	defer window.Stop()
	previous := 0
running:
	for {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-until.C:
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
	var samples, active, confirmed, parallel, conflicts int
	var distribution []int
	failures := map[string]int{}
	calls := map[string][]time.Duration{}
	for i := range logs {
		for _, line := range strings.Split(logs[i].String(), "\n") {
			if data, ok := strings.CutPrefix(line, "worker_stats "); ok {
				var st timings
				check(t, json.Unmarshal([]byte(data), &st))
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
				for op, d := range st.Calls {
					calls[op] = append(calls[op], d...)
				}
			}
		}
	}
	controlMu.Lock()
	for op, d := range controlTimes {
		calls[op] = slices.Clone(d)
	}
	controlMu.Unlock()
	if len(calls["/register"]) < len(ids) || len(calls["/heartbeat"]) < len(ids) || len(calls["/leave"]) < len(ids) {
		t.Fatal("incomplete worker lifecycle")
	}
	t.Logf("parallel=%d conflicts=%d", parallel, conflicts)
	slices.Sort(distribution)
	if n := len(distribution); n > 0 {
		t.Logf("per-worker commits min=%d p50=%d max=%d", distribution[0], distribution[n/2], distribution[n-1])
	}
	for op, d := range calls {
		slices.Sort(d)
		t.Logf("%s n=%d p50=%v p95=%v p99=%v max=%v", op, len(d), d[(len(d)-1)/2], d[(len(d)*95-1)/100], d[(len(d)*99-1)/100], d[len(d)-1])
	}
	var done, bad, unique, live, submitted, lost int
	check(t, db.QueryRow("SELECT count(*) FILTER(WHERE done),count(*) FILTER(WHERE done AND (NOT eligible OR writes<>1 OR answer IS DISTINCT FROM n) OR NOT done AND writes<>0),count(DISTINCT attempt) FROM "+f.name).Scan(&done, &bad, &unique))
	check(t, db.QueryRow("SELECT count(*) FILTER(WHERE active),count(*) FILTER(WHERE data#>>'{End,Reason}'='submitted'),count(*) FILTER(WHERE data#>>'{End,Reason}'='lost') FROM "+f.b.Schema+".attempts").Scan(&live, &submitted, &lost))
	t.Logf("load=%s elapsed=%v sessions=%d active=%d calls_with_error=%v lost=%d confirmed=%d done=%d rate=%.2f/s distinct=%d live=%d invalid=%d submitted=%d", spec, elapsed, samples, active, failures, lost, confirmed, done, float64(done)/elapsed.Seconds(), unique, live, bad, submitted)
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
