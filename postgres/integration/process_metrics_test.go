package integration

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/worker"
)

// 每个 Worker 各自计时。成功响应间隔跨重新注册保留，避免遗漏控制器切换的空窗。
type measuredControl struct {
	worker.Control
	source *measuredSource
	last   time.Time
}

func (m *measuredControl) Heartbeat(ctx context.Context, h protocol.Heartbeat) (protocol.Command, error) {
	start := time.Now()
	v, err := m.Control.Heartbeat(ctx, h)
	now := time.Now()
	s := m.source
	s.record("heartbeat-client", start, err, "")
	if err == nil && v.Session == h.Session {
		s.mu.Lock()
		if !m.last.IsZero() {
			s.Calls["heartbeat-gap"] = append(s.Calls["heartbeat-gap"], now.Sub(m.last))
		}
		m.last = now
		s.mu.Unlock()
	}
	return v, err
}

// 在正式启动前按轮次为每个常驻身份写入已离开的旧代，保持两版输入一致。
// 动态池的故障恢复断言以 Generation > 1 为依据，该用例不能预置旧代。
func seedProcessHistory(t *testing.T, f *fixture, ids []string, dynamic string) {
	t.Helper()
	arg := os.Getenv("YOMI_SPOT_HISTORY_PER_RESIDENT")
	if arg == "" {
		return
	}
	n, err := strconv.Atoi(arg)
	if err != nil || n < 1 || dynamic != "" {
		t.Fatal("history requires a positive generation count and a resident-only pool")
	}
	s, err := pgstate.Open(f.ctx, f.state)
	check(t, err)
	l, err := s.Acquire(f.ctx, pool, "seed", 5*time.Minute)
	check(t, err)
	scope := f.routing.Queue.Scope
	rev, err := s.Commit(f.ctx, state.Change{Lease: l, QueueChange: &state.QueueChange{To: scope, OperationID: "bind"}})
	check(t, err)
	for g := 1; g <= n; g++ {
		rows := make([]state.Session, len(ids))
		for i, id := range ids {
			key := fmt.Sprintf("%013d%013d", g, i)
			sid := protocol.Session{Worker: protocol.WorkerID{Pool: pool, Source: protocol.Resident, ID: id}, Scope: scope, BootID: key, ID: key, Generation: uint64(g)}
			rows[i] = state.Session{ID: sid, Phase: protocol.Registering, RequestedIntent: protocol.Run, CommandVersion: 1, DepartedAt: time.Unix(1700000000+int64(g), 0).UTC()}
		}
		rev, err = s.Commit(f.ctx, state.Change{Lease: l, ExpectedRevision: rev, Sessions: rows})
		check(t, err)
	}
	check(t, s.Release(f.ctx, l))
	snap, err := s.Read(f.ctx, pool)
	check(t, err)
	t.Logf("seeded=%d restored=%d", len(ids)*n, len(snap.Sessions))
}

// 区分进程内不同来源的准入排队和拿到名额后的耗时。只在排空后汇总。
type claimCohort struct {
	workers, committed, conflicts, fallback int
	wait, service                           []time.Duration
}

func (c *claimCohort) add(s timings) {
	c.workers++
	c.committed += s.Committed
	c.conflicts += s.Conflicts
	c.fallback += s.Fallback
	c.wait = append(c.wait, s.Calls["claimed/wait"]...)
	c.service = append(c.service, s.Calls["claimed/outside-wait"]...)
}

func (c *claimCohort) log(t *testing.T, child int, source protocol.Source) {
	stats := func(d []time.Duration) (mean, p99 float64) {
		if len(d) == 0 {
			return 0, 0
		}
		slices.Sort(d)
		var sum time.Duration
		for _, v := range d {
			sum += v
		}
		return float64(sum) / float64(len(d)) / 1e6, float64(d[(len(d)*99-1)/100]) / 1e6
	}
	w, wp := stats(c.wait)
	s, sp := stats(c.service)
	t.Logf("cohort child=%d source=%s workers=%d commits=%d claims=%d conflicts=%d fallback=%d wait_ms=%.3f wait_p99_ms=%.3f service_ms=%.3f service_p99_ms=%.3f",
		child, source, c.workers, c.committed, len(c.wait), c.conflicts, c.fallback, w, wp, s, sp)
}

func logProcessTail(t *testing.T, calls map[string][]time.Duration) {
	for _, op := range []string{"heartbeat-client", "heartbeat-gap", "claimed", "renew"} {
		var slow, severe int
		for _, d := range calls[op] {
			if d > time.Second {
				slow++
			}
			if d > 2*time.Second {
				severe++
			}
		}
		t.Logf("tail %s over1s=%d over2s=%d", op, slow, severe)
	}
	var total, wait time.Duration
	for i, d := range calls["claimed"] {
		total += d
		wait += calls["claimed/wait"][i]
	}
	if total > 0 {
		t.Logf("claimed total=%s wait=%s share=%.2f%%", total, wait, 100*float64(wait)/float64(total))
	}
}
