package integration

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 使用真实的联表查询。每 100 行只有一行可领，优先级和权重来自业务表。
// 同一套负载可在优化前后分别运行，不使用机器相关的时间断言。
func TestSparseBacklog(t *testing.T) {
	for _, size := range []int{10000, 100000} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			f := setup(t, true)
			db := f.b.DB
			_, err := db.Exec("CREATE TABLE " + f.name + "_deps (id text primary key, ready bool NOT NULL)")
			check(t, err)
			_, err = db.Exec("INSERT INTO "+f.name+"(id,n) SELECT i::text,i FROM generate_series(1,$1::int)i", size)
			check(t, err)
			_, err = db.Exec("INSERT INTO " + f.name + "_deps SELECT id,n%100=0 FROM " + f.name)
			check(t, err)
			_, err = db.Exec("ANALYZE " + f.name + "; ANALYZE " + f.name + "_deps")
			check(t, err)
			f.table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
				return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text,n AS priority,ready AS eligible,3 AS weight FROM " + f.name + " JOIN " + f.name + "_deps USING(id) WHERE NOT done"}, nil
			}
			f.scheduler()
			a := f.allocation(1, 1, f.session("cpu", protocol.Resident))
			f.install(a)
			src := f.source(f.b2, nil)
			var sample, claim []time.Duration
			for i := range 6 {
				start := time.Now()
				demand, err := f.q.Demand.Sample(f.ctx, task.SampleRequest{Queue: f.routing.Queue, SampleID: protocol.NewID()})
				check(t, err)
				sample = append(sample, time.Since(start))
				want := int64(size/100 - i)
				if len(demand.Groups) != 1 || demand.Groups[0].Ready != want || demand.Groups[0].ReadyWeight != want*3 {
					t.Fatal(demand.Groups)
				}
				start = time.Now()
				got, err := src.Claim(f.ctx, request(a.Grants[0]))
				check(t, err)
				claim = append(claim, time.Since(start))
				if got.Execution == nil || got.Execution.ID.TaskID != fmt.Sprint(size-i*100) {
					t.Fatal(got)
				}
				d, err := src.Commit(f.ctx, task.Completion{Execution: *got.Execution, Outcome: task.Succeeded, Output: []byte("1")})
				check(t, err)
				if d != task.Applied {
					t.Fatal(d)
				}
			}
			slices.Sort(sample)
			slices.Sort(claim)
			t.Logf("rows=%d eligible=1%% n=6 sample median=%v max=%v claim median=%v max=%v", size, (sample[2]+sample[3])/2, sample[5], (claim[2]+claim[3])/2, claim[5])
		})
	}
}
