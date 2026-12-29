package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 计时包含真实只读事务、候选筛选与汇总，不计迁移和造数。
func BenchmarkMappedSample(b *testing.B) {
	for _, n := range []int{0, 1000, 10000, 100000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			ctx := b.Context()
			db := connect(b)
			binding := pgqueue.Binding{DB: db, Schema: schema(b, db)}
			check(b, pgqueue.Migrate(ctx, binding))
			scope, err := pgqueue.Scope(ctx, binding)
			check(b, err)
			name := binding.Schema + ".items"
			_, err = db.Exec("CREATE TABLE " + name + " (id int PRIMARY KEY)")
			check(b, err)
			_, err = db.Exec("INSERT INTO "+name+" SELECT generate_series(1,$1::int)", n)
			check(b, err)
			ref := protocol.QueueRef{Pool: pool, Scope: scope}
			table := pgqueue.Table{Routing: task.Routing{Queue: ref, Routes: []protocol.Route{route}}, List: func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
				return pgqueue.CandidateQuery{SQL: "SELECT id::text AS task_id,'1'::text AS version FROM " + name}, nil
			}}
			q, err := pgqueue.OpenTableScheduler(ctx, binding, table)
			check(b, err)
			b.ReportAllocs()
			for b.Loop() {
				d, err := q.Demand.Sample(ctx, task.SampleRequest{Queue: ref, SampleID: "sample"})
				check(b, err)
				if n == 0 && len(d.Groups) != 0 || n > 0 && (len(d.Groups) != 1 || d.Groups[0].Ready != int64(n)) {
					b.Fatal("wrong total")
				}
			}
		})
	}
}
