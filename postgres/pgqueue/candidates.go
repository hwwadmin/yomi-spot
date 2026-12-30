package pgqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 按本次事务所需的事实汇总候选。只有实际领取需要保留可由裁决选中的行。
type readPurpose byte

const (
	claimRows readPurpose = iota
	reviewRows
	sampleRows
	expireRows
	typeRows
)

type view struct {
	purpose        readPurpose
	prefix         int
	ranges         []task.ReadyRange
	groups         []task.GroupDemand
	ready, expired []txqueue.Job
	pick           func(context.Context, int64) (txqueue.Job, error)
	active         []txqueue.Attempt
	types          []protocol.TaskType
}

func (v *view) addType(typ protocol.TaskType) {
	if !slices.Contains(v.types, typ) {
		v.types = append(v.types, typ)
	}
}

func (v *view) group(r protocol.Route) *task.GroupDemand {
	for i := range v.groups {
		if v.groups[i].Route == r {
			return &v.groups[i]
		}
	}
	v.groups = append(v.groups, task.GroupDemand{Route: r})
	return &v.groups[len(v.groups)-1]
}

func (v *view) consider(j txqueue.Job, eligible bool, now time.Time) error {
	v.addType(j.Route.Type)
	if j.ActiveID != "" || v.purpose == typeRows {
		return nil
	}
	due := j.ReadyAt
	if j.RetryAt.After(due) {
		due = j.RetryAt
	}
	if !j.Deadline.IsZero() && (!now.Before(j.Deadline) || !due.Before(j.Deadline)) {
		if v.purpose == expireRows {
			v.expired = append(v.expired, j)
		}
	} else if eligible && !due.After(now) {
		switch v.purpose {
		case claimRows, reviewRows:
			if v.purpose == claimRows {
				v.ready = append(v.ready, j)
			}
			if end := len(v.ranges) - 1; end >= 0 && v.ranges[end].Route == j.Route {
				v.ranges[end].Count++
			} else {
				v.ranges = append(v.ranges, task.ReadyRange{Route: j.Route, Count: 1})
			}
		case sampleRows:
			g := v.group(j.Route)
			if due.IsZero() {
				due = now
			}
			if g.Ready == 0 || due.Before(g.OldestReadyAt) {
				g.OldestReadyAt = due
			}
			g.Ready++
			weight := max(1, j.Weight)
			if g.ReadyWeight > math.MaxInt64-weight {
				return errInvalid
			}
			g.ReadyWeight += weight
		}
	}
	return nil
}

func (q *queue) read(ctx context.Context, t *txqueue.Tx, purpose readPurpose, next ...task.Allocation) (view, error) {
	v := view{purpose: purpose}
	if q.table != nil && q.table.UniqueCandidates && len(q.routes) == 1 && (purpose == claimRows || purpose == reviewRows && len(next) == 1) {
		v.prefix, _ = claimPrefix(t, next...)
	}
	// Maintain 已在同一事务中核对并清理尝试。过期筛选只使用各行的 ActiveID。
	if purpose == expireRows && q.table != nil {
		err := q.candidates(ctx, t, &v)
		return v, err
	}
	attempts, err := t.Active(ctx)
	if err != nil {
		return v, err
	}
	for _, a := range attempts {
		v.addType(a.Execution.Route.Type)
		if t.At.Before(a.Execution.ExpiresAt) {
			v.active = append(v.active, a)
		}
	}
	if q.table != nil {
		err = q.candidates(ctx, t, &v)
		return v, err
	}
	rows, err := t.QueryContext(ctx, "SELECT data FROM "+t.Schema+".jobs WHERE pool=$1 AND NOT terminal ORDER BY seq", t.Key)
	if err != nil {
		return v, err
	}
	defer rows.Close()
	for rows.Next() {
		var data []byte
		var j txqueue.Job
		if err = rows.Scan(&data); err != nil {
			return v, err
		}
		if err = json.Unmarshal(data, &j); err != nil {
			return v, err
		}
		if err = v.consider(j, true, t.At); err != nil {
			return v, err
		}
	}
	return v, rows.Err()
}

// 仅将校验过的固定列名拼入查询。业务 SQL 和绑定参数由宿主提供。
func projection(cols []*sql.ColumnType, multi bool) (string, error) {
	present := map[string]bool{}
	for _, col := range cols {
		name := col.Name()
		if present[name] {
			return "", errInvalid
		}
		present[name] = true
		typ := col.DatabaseTypeName()
		switch name {
		case "task_id", "version", "dedup_key", "type_name", "input_version", "output_version":
			if typ != "TEXT" && typ != "VARCHAR" {
				return "", errInvalid
			}
		case "priority", "weight":
			if typ != "INT4" && typ != "INT8" && typ != "INT2" {
				return "", errInvalid
			}
		case "ready_at", "deadline":
			if typ != "TIMESTAMPTZ" {
				return "", errInvalid
			}
		case "eligible":
			if typ != "BOOL" {
				return "", errInvalid
			}
		}
	}
	if !present["task_id"] || !present["version"] {
		return "", errInvalid
	}
	pick := func(name, def string) string {
		if present[name] {
			return "c." + name
		}
		return def
	}
	parts := []string{"c.task_id", "c.version", pick("priority", "0") + " AS priority", pick("ready_at", "NULL::timestamptz") + " AS ready_at", pick("deadline", "NULL::timestamptz"), pick("dedup_key", "NULL::text"), pick("eligible", "true"), pick("weight", "1")}
	for _, name := range []string{"type_name", "input_version", "output_version"} {
		if multi && !present[name] {
			return "", errInvalid
		}
		parts = append(parts, pick(name, "NULL::text"))
	}
	return strings.Join(parts, ","), nil
}

// 每份绑定只保留最近一次显式投影的 SQL 摘要及校验后的固定字段。
// 通配符可能随表结构改变。候选、绑定参数和裁决结果始终重新读取。
type candidateColumns struct {
	key, fields string
	hasDeadline bool
}

func (q *queue) fields(ctx context.Context, t *txqueue.Tx, base string, args []any) (*candidateColumns, error) {
	cacheable := !strings.Contains(base, "*")
	var key string
	if cacheable {
		key = digest([]byte(base))
		if prev := q.columns.Load(); prev != nil && prev.key == key {
			return prev, nil
		}
	}
	rows, err := t.QueryContext(ctx, "SELECT *"+base+" LIMIT 0", args...)
	if err != nil {
		return nil, err
	}
	cols, err := rows.ColumnTypes()
	closeErr := rows.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	fields, err := projection(cols, len(q.routes) > 1)
	if err != nil {
		return nil, err
	}
	c := &candidateColumns{key: key, fields: fields, hasDeadline: slices.ContainsFunc(cols, func(col *sql.ColumnType) bool { return col.Name() == "deadline" })}
	if cacheable {
		q.columns.Store(c)
	}
	return c, nil
}

func (q *queue) candidates(ctx context.Context, t *txqueue.Tx, v *view) error {
	query, err := q.table.List(ctx, t.Ref)
	if err != nil {
		return err
	}
	base := " FROM (" + strings.TrimSuffix(strings.TrimSpace(query.SQL), ";") + "\n) AS c"
	fields, err := q.fields(ctx, t, base, query.Args)
	if err != nil {
		return err
	}
	// 未声明 deadline 的业务表不可能有待过期行，维护周期无需反复聚合整个候选集。
	if v.purpose == expireRows && !fields.hasDeadline {
		return nil
	}
	args := append(slices.Clone(query.Args), t.Key)
	jobs := t.Schema + ".jobs"
	if v.purpose == sampleRows && len(q.routes) == 1 {
		// 终态只需参与排除。将投影放在外连接右侧，避免哈希表和临时文件
		// 携带每条历史任务的 JSON。仍保留终态键，不能让它变成未匹配的新任务。
		jobs = "(SELECT pool,task_id,terminal,CASE WHEN NOT terminal THEN data END AS data FROM " + jobs + ")"
	}
	source := "SELECT " + fields.fields + ",j.data" + base +
		" LEFT JOIN " + jobs + " j ON j.pool=$" + fmt.Sprint(len(args)) + " AND j.task_id=c.task_id" +
		" WHERE j.terminal IS NOT TRUE"
	if len(q.routes) == 1 {
		if v.prefix > 0 {
			// 保留业务索引顺序，按主键探测前缀。避免随 jobs 增长切换到全量哈希连接。
			source = "SELECT " + fields.fields + ",j.data" + base + " LEFT JOIN LATERAL (SELECT terminal,data FROM " + t.Schema + ".jobs WHERE pool=$" + fmt.Sprint(len(args)) + " AND task_id=c.task_id OFFSET 0) j ON true WHERE j.terminal IS NOT TRUE"
		}
		return q.singleRoute(ctx, t, v, source, args)
	}
	// 多路由需要保留各路由交错的顺序。
	stmt := "DECLARE spot_rows NO SCROLL CURSOR FOR " + source + ` ORDER BY priority DESC,ready_at ASC NULLS FIRST,c.task_id COLLATE "C"`
	if _, err = t.ExecContext(ctx, stmt, args...); err != nil {
		return err
	}
	seen := map[string]bool{}
	for {
		page, err := t.QueryContext(ctx, "FETCH FORWARD 256 FROM spot_rows")
		if err != nil {
			return err
		}
		n, err := q.page(t, page, v, seen)
		page.Close()
		if err != nil || n < 256 {
			return err
		}
	}
}

func (q *queue) page(t *txqueue.Tx, rows *sql.Rows, v *view, seen map[string]bool) (int, error) {
	n := 0
	var id, version string
	var priority int
	var weight int64
	var ready, deadline sql.NullTime
	var key, name, in, out sql.NullString
	var eligible bool
	var data []byte
	var j txqueue.Job
	for rows.Next() {
		if err := rows.Scan(&id, &version, &priority, &ready, &deadline, &key, &eligible, &weight, &name, &in, &out, &data); err != nil {
			return n, err
		}
		if weight < 1 {
			return n, errInvalid
		}
		if id == "" || version == "" || seen[id] {
			return n, errors.New("missing or duplicate task identity")
		}
		seen[id] = true
		route := q.table.Routing.Routes[0]
		if len(q.routes) > 1 || name.Valid || in.Valid || out.Valid {
			route = q.routes[protocol.TaskType{Name: name.String, InputVersion: in.String, OutputVersion: out.String}]
			if route.Queue == "" {
				return n, errInvalid
			}
		}
		j = txqueue.Job{}
		if data != nil {
			if err := json.Unmarshal(data, &j); err != nil {
				return n, err
			}
		}
		j.Weight = weight
		j.Reference = task.Reference{Queue: t.Ref, TaskID: id}
		j.Route, j.Version, j.Priority, j.DedupKey = route, version, priority, key.String
		j.ReadyAt, j.Deadline = ready.Time.UTC(), deadline.Time.UTC()
		if deadline.Valid && q.finalizers != nil && q.finalizers[route.Type].expire == nil {
			return n, errInvalid
		}
		if err := v.consider(j, eligible, t.At); err != nil {
			return n, err
		}
		n++
	}
	return n, rows.Err()
}

func jobRow(j txqueue.Job) Row {
	return Row{Weight: max(1, j.Weight), Round: max(1, j.Round), Queue: j.Reference.Queue, TaskID: j.Reference.TaskID, Version: j.Version, Type: j.Route.Type, Priority: j.Priority, ReadyAt: j.ReadyAt, Deadline: j.Deadline, DedupKey: j.DedupKey}
}
