package pgqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type view struct {
	ready, expired []txqueue.Job
	active         []txqueue.Attempt
	types          []protocol.TaskType
}

func (v *view) addType(typ protocol.TaskType) {
	if !slices.Contains(v.types, typ) {
		v.types = append(v.types, typ)
	}
}

func (v *view) consider(j txqueue.Job, eligible bool, now time.Time) {
	v.addType(j.Route.Type)
	if j.ActiveID != "" {
		return
	}
	due := j.ReadyAt
	if j.RetryAt.After(due) {
		due = j.RetryAt
	}
	if !j.Deadline.IsZero() && (!now.Before(j.Deadline) || !due.Before(j.Deadline)) {
		v.expired = append(v.expired, j)
	} else if eligible && !due.After(now) {
		v.ready = append(v.ready, j)
	}
}

func (q *queue) read(ctx context.Context, t *txqueue.Tx) (view, error) {
	var v view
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
		v.consider(j, true, t.At)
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
		case "priority":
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
	parts := []string{"c.task_id", "c.version", pick("priority", "0") + " AS priority", pick("ready_at", "NULL::timestamptz") + " AS ready_at", pick("deadline", "NULL::timestamptz"), pick("dedup_key", "NULL::text"), pick("eligible", "true")}
	for _, name := range []string{"type_name", "input_version", "output_version"} {
		if multi && !present[name] {
			return "", errInvalid
		}
		parts = append(parts, pick(name, "NULL::text"))
	}
	return strings.Join(parts, ","), nil
}

func (q *queue) candidates(ctx context.Context, t *txqueue.Tx, v *view) error {
	query, err := q.table.List(ctx, t.Ref)
	if err != nil {
		return err
	}
	base := " FROM (" + strings.TrimSuffix(strings.TrimSpace(query.SQL), ";") + "\n) AS c"
	rows, err := t.QueryContext(ctx, "SELECT *"+base+" LIMIT 0", query.Args...)
	if err != nil {
		return err
	}
	cols, err := rows.ColumnTypes()
	rows.Close()
	if err != nil {
		return err
	}
	fields, err := projection(cols, len(q.routes) > 1)
	if err != nil {
		return err
	}
	// 游标在本次事务结束时自动销毁，所有页及辅助表使用同一个快照。
	args := append(slices.Clone(query.Args), t.Key)
	stmt := "DECLARE spot_rows NO SCROLL CURSOR FOR SELECT " + fields + ",j.data" + base +
		" LEFT JOIN " + t.Schema + ".jobs j ON j.pool=$" + fmt.Sprint(len(args)) + " AND j.task_id=c.task_id" +
		` WHERE j.terminal IS NOT TRUE ORDER BY priority DESC,ready_at ASC NULLS FIRST,c.task_id COLLATE "C"`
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
	for rows.Next() {
		var id, version string
		var priority int
		var ready, deadline sql.NullTime
		var key, name, in, out sql.NullString
		var eligible bool
		var data []byte
		if err := rows.Scan(&id, &version, &priority, &ready, &deadline, &key, &eligible, &name, &in, &out, &data); err != nil {
			return n, err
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
		var j txqueue.Job
		if data != nil {
			if err := json.Unmarshal(data, &j); err != nil {
				return n, err
			}
		}
		j.Reference = task.Reference{Queue: t.Ref, TaskID: id}
		j.Route, j.Version, j.Priority, j.DedupKey = route, version, priority, key.String
		j.ReadyAt, j.Deadline = ready.Time.UTC(), deadline.Time.UTC()
		v.consider(j, eligible, t.At)
		n++
	}
	return n, rows.Err()
}

func jobRow(j txqueue.Job) Row {
	return Row{Queue: j.Reference.Queue, TaskID: j.Reference.TaskID, Version: j.Version, Type: j.Route.Type, Priority: j.Priority, ReadyAt: j.ReadyAt, Deadline: j.Deadline, DedupKey: j.DedupKey}
}
