package integration

import (
	"fmt"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 真实并发领取、续租和提交。记录端到端等待，不对不同机器设置固定耗时门槛。
func TestLargeBacklogConcurrentClaims(t *testing.T) {
	for _, size := range []int{10000, 100000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) { concurrentBacklog(t, size) })
	}
}

func concurrentBacklog(t *testing.T, size int) {
	f := setup(t, true)
	ctx := f.ctx
	const workers = 4
	_, err := f.b.DB.ExecContext(ctx, "INSERT INTO "+f.name+"(id,n) SELECT i::text,i FROM generate_series(1,$1::int)i", size)
	check(t, err)
	var sessions []protocol.Session
	for i := range workers {
		sessions = append(sessions, f.session(fmt.Sprint("w", i), protocol.Resident))
	}
	a := f.allocation(1, 1, sessions...)
	f.install(a)
	type result struct {
		id                   string
		claim, renew, commit time.Duration
		err                  error
	}
	results := make(chan result, workers)
	start := make(chan struct{})
	for _, g := range a.Grants {
		src := f.source(f.b2, nil)
		go func() {
			<-start
			var r result
			defer func() { results <- r }()
			begin := time.Now()
			got, err := src.Claim(ctx, request(g))
			r.claim = time.Since(begin)
			if err != nil || got.Execution == nil {
				r.err = fmt.Errorf("claim %s: %v", got.Decision, err)
				return
			}
			r.id = got.Execution.ID.TaskID
			begin = time.Now()
			x, d, err := src.Renew(ctx, task.Renewal{Execution: *got.Execution, RequestID: protocol.NewID()})
			r.renew = time.Since(begin)
			if err != nil || d != task.Applied {
				r.err = fmt.Errorf("renew %s: %v", d, err)
				return
			}
			begin = time.Now()
			d, err = src.Commit(ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
			r.commit = time.Since(begin)
			if err != nil || d != task.Applied {
				r.err = fmt.Errorf("commit %s: %v", d, err)
			}
		}()
	}
	close(start)
	seen := map[string]bool{}
	var claimMax, renewMax, commitMax time.Duration
	for range workers {
		r := <-results
		if r.err != nil || r.id == "" || seen[r.id] {
			t.Errorf("invalid concurrent result %q %v", r.id, r.err)
		}
		seen[r.id] = true
		claimMax = max(claimMax, r.claim)
		renewMax = max(renewMax, r.renew)
		commitMax = max(commitMax, r.commit)
	}
	demand, err := f.q.Demand.Sample(ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: "after"})
	check(t, err)
	if len(demand.Groups) != 1 || demand.Groups[0].Ready != int64(size-workers) || demand.Groups[0].InFlight != 0 {
		t.Fatal(demand.Groups)
	}
	var writes, distinct int
	check(t, f.b.DB.QueryRow("SELECT sum(writes),count(DISTINCT attempt) FROM "+f.name).Scan(&writes, &distinct))
	if writes != workers || distinct != workers {
		t.Fatal("unexpected effects", writes, distinct)
	}
	t.Logf("backlog=%d, workers=%d, max claim=%v, max renew=%v, max commit=%v", size, workers, claimMax, renewMax, commitMax)
}
