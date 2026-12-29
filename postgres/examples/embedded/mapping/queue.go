// Package mapping 演示对接一张已有的报表导出表。控制端和 Worker 分别用自己的连接池装配。
package mapping

import (
	"context"
	"database/sql"
	"errors"

	"github.com/hwwadmin/yomi-spot/examples/artifacts/contract"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Table 提供两端共用的候选查询。示例把 exports 放在显式指定且已校验的 schema。
func Table(ctx context.Context, b pgqueue.Binding) (pgqueue.Table, error) {
	table, err := pgqueue.SingleTable(ctx, b, protocol.Pool{Namespace: "examples", Name: "export"}, "reports", contract.Export.Type)
	if err != nil {
		return table, err
	}
	if b.Schema == "" {
		return table, errors.New("missing example schema")
	}
	name := "\"" + b.Schema + "\".exports"
	// exports.id 是主键，revision、priority 非空，查询没有放大行数的关联。
	table.UniqueCandidates = true
	table.List = func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id, revision::text AS version, ready_at, priority FROM " + name + " WHERE status='pending'"}, nil
	}
	return table, nil
}

// Queue 为执行端额外装配加载和写回。
func Queue(ctx context.Context, b pgqueue.Binding) (pgqueue.Table, pgqueue.Mapping[int, contract.Result], error) {
	mapping := pgqueue.Mapping[int, contract.Result]{Definition: contract.Export}
	table, err := Table(ctx, b)
	if err != nil {
		return table, mapping, err
	}
	name := "\"" + b.Schema + "\".exports"
	mapping.Load = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		var rows int
		err := tx.QueryRowContext(ctx, "SELECT row_count FROM "+name+" WHERE id=$1 AND revision=$2 AND status='pending' FOR UPDATE", r.TaskID, r.Version).Scan(&rows)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, pgqueue.RowChanged, nil
		}
		if err != nil {
			return 0, "", err
		}
		if rows < 1 {
			return 0, pgqueue.InvalidRow, nil
		}
		return rows, pgqueue.Loaded, nil
	}
	mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, result pgqueue.TableResult[contract.Result]) (pgqueue.WriteResult, error) {
		status := string(result.Outcome)
		if result.Outcome == task.Retryable {
			status = "pending"
		}
		res, err := tx.ExecContext(ctx, "UPDATE "+name+" SET status=$3,directory=$4 WHERE id=$1 AND revision=$2 AND status='pending'", r.TaskID, r.Version, status, result.Output.Directory)
		if err != nil {
			return "", err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return "", err
		}
		if n == 0 {
			return pgqueue.Superseded, err
		}
		return pgqueue.Written, err
	}
	return table, mapping, nil
}
