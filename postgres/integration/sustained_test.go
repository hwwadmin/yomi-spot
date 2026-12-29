package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// YOMI_SPOT_LOAD=100000/10/1/5m 指定总行数、并发会话、初始就绪百分比和持续时间。
// 使用同池真实授权，持续发起领取、续期和提交，停止发起后等所有在途事务结束。
func TestSustainedClaims(t *testing.T) {
	spec := os.Getenv("YOMI_SPOT_LOAD")
	if spec == "" {
		spec = "10000/6/100/2s"
	}
	parts := strings.Split(spec, "/")
	if len(parts) != 4 {
		t.Fatal("expected rows/workers/percent/duration")
	}
	num := func(s string) int { n, err := strconv.Atoi(s); check(t, err); return n }
	size, workers, pct := num(parts[0]), num(parts[1]), num(parts[2])
	duration, err := time.ParseDuration(parts[3])
	check(t, err)
	if size < 100 || size%100 != 0 || workers < 1 || pct < 0 || pct > 100 || duration <= 0 {
		t.Fatal("invalid load parameters")
	}
	f := setup(t, true)
	ctx, db := f.ctx, f.b.DB
	_, err = db.Exec("INSERT INTO "+f.name+"(id,n,eligible) SELECT i::text,i,i%100<$2 FROM generate_series(1,$1::int)i", size, pct)
	check(t, err)
	_, err = db.Exec("CREATE INDEX ON " + f.name + "(id COLLATE \"C\") WHERE eligible AND NOT done; ANALYZE " + f.name)
	check(t, err)
	f.table.UniqueCandidates = os.Getenv("YOMI_SPOT_LOAD_STRICT") != "1"
	f.table.ParallelClaims = f.table.UniqueCandidates && os.Getenv("YOMI_SPOT_LOAD_SERIAL") != "1"
	f.table.SingleRowFinish = f.table.ParallelClaims && os.Getenv("YOMI_SPOT_LOAD_SSI") != "1"
	f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,eligible FROM " + f.name + " WHERE NOT done"}, nil
	}
	f.scheduler()
	sessions := make([]protocol.Session, workers)
	for i := range sessions {
		sessions[i] = f.session(fmt.Sprintf("load-%d", i), protocol.Spot)
	}
	a := f.allocation(1, 1, sessions...)
	for i := range a.Grants {
		a.Grants[i].Allowance.ExpiresAt = time.Now().UTC().Add(duration + 5*time.Minute)
	}
	f.install(a)
	// 同一个进程共用连接池。每个会话独立发请求，记录包括等待连接的时间。
	f.b2.DB.SetMaxOpenConns(12)
	f.b2.DB.SetMaxIdleConns(12)
	if override := os.Getenv("YOMI_SPOT_LOAD_TIMEOUT"); override != "" {
		f.b2.TransactionTimeout, err = time.ParseDuration(override)
		check(t, err)
		t.Log("worker transaction timeout", f.b2.TransactionTimeout)
	}
	sources := []pgqueue.TableSource{f.source(f.b2, nil)}
	if os.Getenv("YOMI_SPOT_LOAD_SPLIT") == "1" {
		b := f.b2
		b.DB = f.b.DB
		sources = append(sources, f.source(b, nil))
		t.Log("two independent connection pools")
	}
	recoverErrors := os.Getenv("YOMI_SPOT_LOAD_CONTINUE") == "1"
	type report struct {
		stages               []pgqueue.ClaimStats
		recovered, fenced    int
		claim, renew, commit []time.Duration
		empty                int
	}
	stats := make([]report, workers)
	var wg sync.WaitGroup
	start := time.Now()
	until := start.Add(duration)
	for i, g := range a.Grants {
		wg.Go(func() {
			s := &stats[i]
			src := sources[i%len(sources)]
			for time.Now().Before(until) {
				begin := time.Now()
				req := request(g)
				var st pgqueue.ClaimStats
				r, err := src.Claim(pgqueue.MeasureClaim(ctx, &st), req)
				s.stages = append(s.stages, st)
				s.claim = append(s.claim, time.Since(begin))
				if err != nil && recoverErrors {
					req.LookupOnly = true
					r, err = src.Claim(ctx, req)
					if err == nil {
						s.recovered++
						if r.Decision == task.NotApplied && r.Execution == nil {
							s.fenced++
							continue
						}
					}
				}
				if err != nil {
					t.Errorf("session %d claim: %v", i, err)
					return
				}
				if r.Execution == nil {
					if r.Decision != task.NotApplied || r.Reason != task.NoMatchingWork {
						t.Errorf("empty decision %v %v", r.Decision, r.Reason)
						return
					}
					s.empty++
					time.Sleep(min(3*time.Second, time.Until(until)))
					continue
				}
				if r.Decision != task.Applied || r.Execution.ID.Session != g.Session {
					t.Error("invalid claim")
					return
				}
				begin = time.Now()
				renewal := task.Renewal{Execution: *r.Execution, RequestID: protocol.NewID()}
				x, d, err := src.Renew(ctx, renewal)
				if err != nil && recoverErrors {
					x, d, err = src.Renew(ctx, renewal)
					s.recovered++
				}
				s.renew = append(s.renew, time.Since(begin))
				if err != nil || d != task.Applied {
					t.Errorf("session %d renewal %s %v", i, d, err)
					return
				}
				begin = time.Now()
				completion := task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")}
				d, err = src.Commit(ctx, completion)
				if err != nil && recoverErrors {
					d, err = src.ResolveCommit(ctx, x.ID)
					if err == nil && d == task.NotApplied {
						d, err = src.Commit(ctx, completion)
					}
					s.recovered++
				}
				s.commit = append(s.commit, time.Since(begin))
				if err != nil || d != task.Applied {
					t.Errorf("session %d commit %s %v", i, d, err)
					return
				}
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	var all report
	active, polled := 0, 0
	for _, s := range stats {
		all.claim = append(all.claim, s.claim...)
		all.renew = append(all.renew, s.renew...)
		all.commit = append(all.commit, s.commit...)
		all.empty += s.empty
		all.stages = append(all.stages, s.stages...)
		all.recovered += s.recovered
		all.fenced += s.fenced
		if len(s.claim) > 0 {
			polled++
		}
		if len(s.commit) > 0 {
			active++
		}
	}
	printStats := func(name string, d []time.Duration) {
		if len(d) == 0 {
			return
		}
		slices.Sort(d)
		q := func(p int) time.Duration { return d[(len(d)*p-1)/100].Round(time.Microsecond) }
		t.Logf("%s n=%d p50=%v p95=%v p99=%v max=%v", name, len(d), q(50), q(95), q(99), q(100))
	}
	var parallel, conflicts int
	stageTimes := map[string][]time.Duration{}
	for _, st := range all.stages {
		addStages(stageTimes, st)
		if st.Parallel {
			parallel++
		}
		conflicts += st.Conflicts
	}
	for name, d := range stageTimes {
		printStats(name, d)
	}
	t.Logf("parallel=%d conflicts=%d recovered=%d fenced=%d", parallel, conflicts, all.recovered, all.fenced)
	for i, b := range []*sql.DB{f.b.DB, f.b2.DB} {
		st := b.Stats()
		t.Logf("pool=%d waits=%d time=%v", i, st.WaitCount, st.WaitDuration)
	}
	printStats("claim", all.claim)
	printStats("renew", all.renew)
	printStats("commit", all.commit)
	var done, unique, writes, invalid, claims, live int
	check(t, db.QueryRow("SELECT count(*) FILTER (WHERE done),count(DISTINCT attempt),sum(writes),count(*) FILTER (WHERE done AND (NOT eligible OR writes<>1 OR answer IS DISTINCT FROM 1)) FROM "+f.name).Scan(&done, &unique, &writes, &invalid))
	check(t, db.QueryRow("SELECT count(*) FROM "+f.b.Schema+".claims").Scan(&claims))
	check(t, db.QueryRow("SELECT count(*) FROM "+f.b.Schema+".attempts WHERE active").Scan(&live))
	t.Logf("workload=%s elapsed=%s active_sessions=%d done=%d rate=%.2f/s empty=%d claims=%d live=%d writes=%d unique=%d invalid=%d", spec, elapsed, active, done, float64(done)/elapsed.Seconds(), all.empty, claims, live, writes, unique, invalid)
	f.checkLoadLedger()
	if claims != len(all.claim) || done != len(all.commit) || done != len(all.renew) || claims != done+all.empty+all.fenced || live != 0 || unique != done || writes != done || invalid != 0 || pct > 0 && done == 0 || pct == 0 && all.empty == 0 {
		t.Fatal("load consistency mismatch")
	}
	if polled != workers || size/100*pct >= workers && active != workers {
		t.Fatal("session made no progress", polled, active, workers)
	}
	d, err := f.q.Demand.Sample(ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "final"})
	check(t, err)
	var remain int64
	for _, g := range d.Groups {
		remain += g.Ready
		if g.InFlight != 0 {
			t.Fatal(g)
		}
	}
	if int64(size/100*pct-done) != remain {
		t.Fatal("remaining", remain)
	}
}

// 逐项核对任务和尝试的对应关系，避免总数相同掩盖错写或串行错配。
func (f *fixture) checkLoadLedger() {
	f.t.Helper()
	schema := f.b.Schema
	var mismatch int
	check(f.t, f.b.DB.QueryRow(`
 WITH ledger AS (
  SELECT id,attempt FROM `+f.name+` WHERE done
  UNION ALL SELECT task_id,id FROM `+schema+`.attempts WHERE data#>>'{End,Reason}'='submitted'
  UNION ALL SELECT task_id,data#>>'{Terminal,AttemptID}' FROM `+schema+`.jobs WHERE terminal
 ), missing AS (
  SELECT id,attempt FROM ledger GROUP BY id,attempt HAVING count(*)<>3 OR attempt IS NULL
 ), issued AS (
  SELECT task_id,id AS attempt FROM `+schema+`.attempts
  UNION ALL SELECT data->>'TaskID',data->>'AttemptID' FROM `+schema+`.claims WHERE data->>'Decision'='applied'
 ), unmatched AS (
  SELECT task_id,attempt FROM issued GROUP BY task_id,attempt HAVING count(*)<>2 OR attempt IS NULL
 )
 SELECT (SELECT count(*) FROM missing)+(SELECT count(*) FROM unmatched)`).Scan(&mismatch))
	if mismatch != 0 {
		f.t.Fatal("attempt ledger mismatch", mismatch)
	}
}

func addStages(m map[string][]time.Duration, s pgqueue.ClaimStats) {
	for k, d := range map[string]time.Duration{"wait": s.Wait, "begin": s.Begin, "bind": s.Bind, "read": s.Read, "decide": s.Decide, "load": s.Load, "write": s.Write, "tx-commit": s.Commit} {
		m["claim/"+k] = append(m["claim/"+k], d)
	}
}
