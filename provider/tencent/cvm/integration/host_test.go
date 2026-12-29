package integration

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm/integration/internal/smoke"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

// 单台联调的宿主传输。证书由测试 CA 绑定实例 ID，身份不取自注册消息。
type host struct {
	control                 engine.Engine
	queue                   *testkit.Queue
	scope                   provider.Scope
	mu                      sync.Mutex
	instance                protocol.InstanceID
	session                 protocol.Session
	ready, allowed, drained bool
}

func (h *host) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		w.WriteHeader(403)
		return
	}
	names := r.TLS.PeerCertificates[0].DNSNames
	if len(names) != 1 || !strings.HasPrefix(names[0], "ins-") {
		w.WriteHeader(403)
		return
	}
	instance := protocol.InstanceID{Provider: h.scope.Provider, Account: h.scope.Account, Region: h.scope.Region, ID: names[0]}
	actor := engine.Identity{Principal: "smoke", Instance: &instance}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	ctx := r.Context()
	var out any
	err := errors.New("invalid request")
	h.mu.Lock()
	defer h.mu.Unlock()
	if r.URL.Path != "/deployment" && r.URL.Path != "/register" && (h.instance != instance || h.session.ID == "") {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	switch r.URL.Path {
	case "/deployment":
		var report deploy.Report
		if dec.Decode(&report) == nil && report.Instance == instance && report.Stage == deploy.Starting && report.FailureCode == "" {
			err = h.control.ReportDeployment(ctx, actor, report)
			out = struct{}{}
		}
	case "/register":
		var reg protocol.Registration
		if dec.Decode(&reg) == nil && reg.Source == protocol.Spot {
			var registered protocol.Registered
			registered, err = h.control.Register(ctx, actor, reg)
			if err == nil {
				h.instance = instance
				if h.session != registered.Session {
					h.ready, h.allowed, h.drained = false, false, false
				}
				h.session = registered.Session
			}
			out = registered
		}
	case "/heartbeat":
		var hb protocol.Heartbeat
		if dec.Decode(&hb) == nil && hb.Session == h.session {
			var cmd protocol.Command
			cmd, err = h.control.Heartbeat(ctx, actor, hb)
			if err == nil {
				h.ready = h.ready || hb.Phase == protocol.Ready
				h.allowed = h.allowed || h.ready && cmd.Permit != nil && cmd.Permit.Quota > 0
				h.drained = h.drained || hb.Applied.Drained && hb.Applied.ClaimsStopped && hb.Occupied.Empty()
			}
			out = cmd
		}
	case "/claim":
		var req task.ClaimRequest
		if dec.Decode(&req) == nil && req.Session == h.session && h.allowed {
			req.Decide = task.BindClaim(req, 0)
			out, err = h.queue.Claim(ctx, req)
		}
	case "/commit":
		var c task.Completion
		if dec.Decode(&c) == nil && c.Execution.ID.Session == h.session {
			out, err = h.queue.Commit(ctx, c)
		}
	case "/release":
		var x task.Execution
		if dec.Decode(&x) == nil && x.ID.Session == h.session {
			out, err = h.queue.Release(ctx, x)
		}
	case "/leave":
		var d protocol.Departure
		if dec.Decode(&d) == nil && d.Session == h.session {
			err = h.control.Leave(ctx, actor, d)
			out = struct{}{}
		}
	}
	if errors.Is(err, protocol.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		return
	}
	_ = json.NewEncoder(w).Encode(out)
}

type hostTLS struct{ Listen, CA, Cert, Key string }

func startHost(t *testing.T, c hostTLS, h *host) string {
	t.Helper()
	pem, err := os.ReadFile(c.CA)
	must(t, err)
	cert, err := tls.LoadX509KeyPair(c.Cert, c.Key)
	must(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) || c.Listen == "" {
		t.Fatal("invalid smoke host configuration")
	}
	l, err := net.Listen("tcp", c.Listen)
	must(t, err)
	server := &http.Server{Handler: h, ReadTimeout: 8 * time.Second, WriteTimeout: 8 * time.Second, MaxHeaderBytes: 16 << 10,
		TLSConfig: &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}}
	go func() { _ = server.ServeTLS(l, "", "") }()
	t.Cleanup(func() { _ = server.Close() })
	return "https://" + l.Addr().String()
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newHost(scope provider.Scope) *host {
	return &host{scope: scope, control: engine.New(), queue: &testkit.Queue{Ref: smoke.Ref, Route: smoke.Route}}
}

// 两种环境使用相同的调度、认证、任务与验收条件，每小时采购上限固定为一台。
func exercise(t *testing.T, h *host, a *cvm.Adapter, candidate provider.Candidate, d deploy.Deployment, live bool) {
	t.Helper()
	wait, interval := 30*time.Second, 70*time.Millisecond
	if live {
		wait, interval = 10*time.Minute, 3*time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	store := &testkit.Store{}
	done := make(chan error, 1)
	go func() {
		done <- h.control.Run(ctx, engine.Config{ControllerID: "smoke", Timing: engine.Timing{ReconcileInterval: interval, OperationTimeout: 12 * time.Second}}, engine.Dependencies{Store: store})
	}()
	defer func() {
		cancel()
		<-done
		if snap, err := store.Read(context.Background(), smoke.Pool); err == nil {
			for _, op := range snap.Operations {
				t.Logf("operation=%s kind=%s request=%s status=%s failure=%s", op.ID, op.Kind, op.RequestID, op.Status, op.Failure)
			}
			cleanup(t, a, snap, interval)
		} else if live {
			t.Errorf("read cleanup ledger: %v", err)
		}
	}()
	d.ReadyTimeout = wait * 2 / 3
	d.MaxConsecutiveFailures = 1
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: smoke.Ref, Routes: []protocol.Route{smoke.Route}},
		Spot: &engine.SpotConfig{Deployment: d, Scaling: engine.ScalingPolicy{MaxSpotNodes: 1, Limits: engine.ScalingLimits{MaxCreatePerStep: 1, MaxPurchasesPerHour: 1},
			Windows: engine.ScalingWindows{RequiredSamples: 1, MinUptime: time.Millisecond, IdleTimeout: 2 * interval, ScaleInWindow: 3 * interval}}}}
	queue, err := task.SchedulerFor(h.queue)
	must(t, err)
	_, err = h.control.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: queue, Providers: []engine.ProviderBinding{{Profile: provider.Profile{Scope: h.scope, Candidates: []provider.Candidate{candidate}}, Provider: a}}})
	must(t, err)
	start := time.Now()
	h.queue.Submit([]byte("7"))
	var last state.NodePhase
	for {
		v, err := h.control.Inspect(ctx, smoke.Pool)
		must(t, err)
		if len(v.Nodes) > 1 {
			t.Fatal("one-node cap exceeded")
		}
		if len(v.Nodes) == 1 {
			n := v.Nodes[0]
			if last != n.Phase {
				last = n.Phase
				t.Logf("elapsed=%s node=%s operation=%s phase=%s instance=%v", time.Since(start).Round(time.Millisecond), n.Owner.NodeID, n.Owner.CreateOperationID, n.Phase, n.Instance)
			}
			if n.Phase == state.Ended {
				results := h.queue.Results()
				h.mu.Lock()
				verified := n.Instance != nil && h.instance == *n.Instance && h.session.ID != "" && h.ready && h.allowed && h.drained
				h.mu.Unlock()
				if !verified || n.Observed != provider.Released || v.Capacity.AllocatedSpotNodes != 0 || len(results) != 1 || results[0].Outcome != task.Succeeded || string(results[0].Output) != "49" || results[0].Execution.ID.Session.Worker.Source != protocol.Spot {
					t.Fatalf("incomplete lifecycle, phase=%s observed=%s reason=%s results=%d", n.Phase, n.Observed, n.AnomalyCode, len(results))
				}
				snap, err := store.Read(ctx, smoke.Pool)
				must(t, err)
				if len(snap.Purchases) != 1 || len(snap.Operations) != 2 {
					t.Fatal("unexpected purchase or operation count")
				}
				t.Log("verified startup, registration, ready, grant, 7² = 49, stopped claims, drain and release")
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timeout phase=%s blockers=%v", last, v.Blockers)
		case <-time.After(interval):
		}
	}
}
