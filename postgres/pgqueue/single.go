package pgqueue

import (
	"context"
	"database/sql"
	"fmt"
	"slices"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

const candidateOrder = ` ORDER BY priority DESC,ready_at ASC NULLS FIRST,task_id COLLATE "C"`

func claimPrefix(t *txqueue.Tx, next ...task.Allocation) (int, bool) {
	// 授权复核会先按旧授权检查有条件的撤回，再按新授权计算预留。
	// 对单路由，两次匹配都不可能消耗超过各自有效常驻总额度的任务。
	limit := 1
	for _, a := range append(next, t.Allocation) {
		n := 1
		for _, g := range a.Grants {
			if g.Session.Worker.Source == protocol.Resident && t.At.Before(g.Allowance.ExpiresAt) {
				if g.Allowance.Quota < 0 || g.Allowance.Quota > 4096-n {
					return 0, false
				}
				n += g.Allowance.Quota
			}
		}
		limit = max(limit, n)
	}
	return limit, true
}

// 单路由所有就绪项属于一个连续区间。保留原裁决和预留偏移，只将计数、
// 校验及选中行留在数据库处理。两次读取使用同一快照、同一时刻和相同参数。
func (q *queue) singleRoute(ctx context.Context, t *txqueue.Tx, v *view, source string, args []any) error {
	route := q.table.Routing.Routes[0]
	args = append(args, t.At)
	now := fmt.Sprintf("$%d::timestamptz", len(args))
	base := `WITH candidates(task_id,version,priority,ready_at,deadline,dedup_key,eligible,weight,type_name,input_version,output_version,data) AS (` + source + `),
 facts AS (SELECT *,GREATEST(NULLIF(ready_at,'0001-01-01 00:00:00+00'::timestamptz),
 NULLIF(data->>'RetryAt','0001-01-01T00:00:00Z')::timestamptz) AS due,
 COALESCE(data->>'ActiveID','')='' AS idle FROM candidates),
 rows AS (SELECT *,idle AND eligible AND COALESCE(due,` + now + `)<=` + now + `
 AND (deadline IS NULL OR deadline='0001-01-01 00:00:00+00'::timestamptz OR deadline>` + now + `) AS ready FROM facts) `
	// 单路由匹配最多占用所有有效常驻额度的总和 R，单次最多再分配 1 份。
	// 读取前 R+1 行足以确定所有常驻预留、停滞和本次选择。不能用于采样或多路由。
	if limit := v.prefix; limit > 0 {
		// 统计更新后 LATERAL 的估算成本可能触发每次查询重新编译，
		// 实际只取少量索引行。限制在本次领取事务，避免影响连接池。
		if !t.Parallel {
			if _, err := t.ExecContext(ctx, "SET LOCAL jit = off"); err != nil {
				return err
			}
		}
		read := "SELECT task_id,version,priority,ready_at,deadline,dedup_key,eligible,weight,type_name,input_version,output_version,data FROM rows WHERE ready" + candidateOrder
		if t.Parallel {
			// 先保留完整的常驻队首，再排除快照开始时正被领取的候选。
			// CASE 避免为跳过的候选加锁。新出现的竞争仍由原事务锁裁决。
			args = append(args, txqueue.Key(t.Ref), t.BusyKeys)
			key := fmt.Sprintf("hashtextextended(task_id,hashtextextended($%d::text,0))", len(args)-1)
			read = fmt.Sprintf(`SELECT * FROM (%s OFFSET %d) ordered
				WHERE CASE WHEN %[3]s = ANY($%[4]d::bigint[]) THEN false
				ELSE pg_try_advisory_xact_lock(%[3]s) END LIMIT 1`, read, t.Protected, key, len(args))
		} else {
			read += fmt.Sprintf(" LIMIT %d", limit)
		}
		rows, err := t.QueryContext(ctx, base+read, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		_, err = q.page(t, rows, v, map[string]bool{})
		// 缺少保守前缀以外的任务时，整池复核实际常驻空闲量，避免常驻忙碌时闲置竞价。
		if err == nil && t.Protected > 0 && len(v.ready) == 0 {
			// 同一快照完全无工作时，无需为了空领锁整池。去掉两个任务锁参数。
			var anyReady bool
			if err := t.QueryRowContext(ctx, base+"SELECT EXISTS(SELECT 1 FROM rows WHERE ready)", args[:len(args)-2]...).Scan(&anyReady); err != nil || !anyReady {
				return err
			}
			txqueue.Trace(ctx).Fallback = "resident_prefix"
			return txqueue.ErrWholePool
		}
		return err
	}
	// 全量复核需要连接任务元数据。并行哈希可能在候选量增大时耗尽容器共享内存，
	// 单进程聚合可按 work_mem 分批落盘。仅影响本次短事务，不更改连接池默认参数。
	if _, err := t.ExecContext(ctx, "SET LOCAL max_parallel_workers_per_gather = 0"); err != nil {
		return err
	}
	// 计数包含所有未终结行。不可领取的行也需拒绝重复 ID、非法类型和权重。
	verify := slices.Clone(args)
	bind := func(x string) string { verify = append(verify, x); return fmt.Sprintf("$%d", len(verify)) }
	valid := `task_id<>'' AND version<>'' AND priority IS NOT NULL AND eligible IS NOT NULL AND weight>0 AND
 ((type_name IS NULL AND input_version IS NULL AND output_version IS NULL) OR
 (type_name=` + bind(route.Type.Name) + ` AND input_version=` + bind(route.Type.InputVersion) + ` AND output_version=` + bind(route.Type.OutputVersion) + `))`
	if q.finalizers != nil && q.finalizers[route.Type].expire == nil {
		valid += " AND deadline IS NULL"
	}
	var total, ready, weight int64
	var ok bool
	var oldest sql.NullTime
	expired := "idle AND deadline IS NOT NULL AND deadline<>'0001-01-01 00:00:00+00'::timestamptz AND (deadline<=" + now + " OR due>=deadline)"
	agg := `SELECT count(*),count(*)=count(DISTINCT task_id COLLATE "C") AND COALESCE(bool_and((` + valid + `) IS TRUE),true)`
	dest := []any{&total, &ok}
	var hasExpired bool
	switch v.purpose {
	case sampleRows:
		agg += ",count(*) FILTER (WHERE ready),COALESCE(sum(weight) FILTER (WHERE ready),0),min(COALESCE(due," + now + ")) FILTER (WHERE ready)"
		dest = append(dest, &ready, &weight, &oldest)
	case claimRows, reviewRows:
		agg += ",count(*) FILTER (WHERE ready)"
		dest = append(dest, &ready)
	case expireRows:
		agg += ",COALESCE(bool_or(" + expired + "),false)"
		dest = append(dest, &hasExpired)
	}
	if err := t.QueryRowContext(ctx, base+agg+" FROM rows", verify...).Scan(dest...); err != nil {
		return err
	}
	if !ok {
		return errInvalid
	}
	if total != 0 {
		v.addType(route.Type)
	}
	if ready > 0 {
		switch v.purpose {
		case sampleRows:
			g := v.group(route)
			g.Ready, g.ReadyWeight, g.OldestReadyAt = ready, weight, oldest.Time.UTC()
		case claimRows, reviewRows:
			v.ranges = []task.ReadyRange{{Route: route, Count: ready}}
		}
	}
	const order = candidateOrder
	// 与通用路径共享逐行解码及有效性校验。
	read := func(ctx context.Context, dst *view, where string, params []any) error {
		rows, err := t.QueryContext(ctx, base+"SELECT task_id,version,priority,ready_at,deadline,dedup_key,eligible,weight,type_name,input_version,output_version,data FROM rows WHERE "+where, params...)
		if err != nil {
			return err
		}
		defer rows.Close()
		_, err = q.page(t, rows, dst, map[string]bool{})
		return err
	}
	if hasExpired {
		return read(ctx, v, expired+order, args)
	}
	if v.purpose == claimRows && ready > 0 {
		v.pick = func(ctx context.Context, index int64) (txqueue.Job, error) {
			selected := view{purpose: claimRows}
			err := read(ctx, &selected, "ready"+order+fmt.Sprintf(" LIMIT 1 OFFSET $%d", len(args)+1), append(args, index))
			if err != nil {
				return txqueue.Job{}, err
			}
			if len(selected.ready) != 1 {
				return txqueue.Job{}, txqueue.ErrChanged
			}
			return selected.ready[0], nil
		}
	}
	return nil
}
