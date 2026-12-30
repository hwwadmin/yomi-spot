package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 计时包含真实只读事务、候选筛选与汇总，不计迁移和造数。
func BenchmarkMappedSample(b *testing.B) {
	for _, tc := range []struct{ n, history int }{{0, 0}, {1000, 0}, {10000, 0}, {100000, 0}, {300000, 200000}} {
		n := tc.n
		label := fmt.Sprint(n)
		if tc.history > 0 {
			label += fmt.Sprintf("-history-%d", tc.history)
		}
		b.Run(label, func(b *testing.B) {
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
			// 业务表已排除完成任务，SDK 仍保存终态历史。模拟带结果元数据的宽行，
			// 覆盖哈希连接分批写临时文件的情况，不能只在空 jobs 表上测聚合。
			if tc.history > 0 {
				key, err := json.Marshal(pool)
				check(b, err)
				_, err = db.Exec("INSERT INTO "+binding.Schema+`.jobs(pool,task_id,terminal,data)
					SELECT $1,($2::int+i)::text,true,jsonb_build_object('history',repeat('x',1200))
					FROM generate_series(1,$3::int) i`, string(key), n, tc.history)
				check(b, err)
				_, err = db.Exec("ANALYZE " + name + "; ANALYZE " + binding.Schema + ".jobs")
				check(b, err)
			}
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
