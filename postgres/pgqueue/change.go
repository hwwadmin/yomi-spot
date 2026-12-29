package pgqueue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/task"
)

// RowUpdate 在 SDK 管理操作成功后，条件更新唯一业务行并返回该语句的结果。
// 允许在同一事务内操作其他表。冲突可能重放回调，禁止自行结束事务或执行外部副作用。
type RowUpdate func(context.Context, *sql.Tx) (sql.Result, error)

// ErrCommitUnknown 表示管理事务提交回执不明，应核对领域状态、轮次和操作记录。
var ErrCommitUnknown = errors.New("pgqueue: management commit unknown")

// Affected 让使用 ORM 的 RowUpdate 直接返回受影响行数和错误。
func Affected(n int64, err error) (sql.Result, error) { return driver.RowsAffected(n), err }

type managementRequest struct{ id, params string }

// WithRequest 返回供一次托管操作及其重试使用的副本。params 是宿主稳定的
// 业务参数标识，不含密钥。相同 ID 的操作、任务、轮次或参数改变均拒绝。
// 不影响借用调用方事务的 *Tx 方法。
func (m TableManager) WithRequest(id, params string) *TableManager {
	m.request = &managementRequest{id, params}
	return &m
}

type ChangeReceipt struct {
	Operation, TaskID    string
	ExpectedRound, Round uint64
}

// Receipt 返回已提交的管理操作。未查到时原事务仍可能在途，只可用原请求重试。
func (m *TableManager) Receipt(ctx context.Context, id string) (ChangeReceipt, bool, error) {
	return m.receipt(ctx, id, "")
}
func (m *TableManager) receipt(ctx context.Context, id, fingerprint string) (ChangeReceipt, bool, error) {
	var out ChangeReceipt
	if id == "" || len(id) > 256 {
		return out, false, errInvalid
	}
	var raw []byte
	var stored string
	_, err := m.db.Execution(ctx, m.queue, task.ExecutionID{}, txqueue.Observe, func(ctx context.Context, t *txqueue.Tx) error {
		return t.QueryRowContext(ctx, "SELECT receipt,fingerprint FROM "+t.Schema+".management_receipts WHERE pool=$1 AND request_id=$2", t.Key, id).Scan(&raw, &stored)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return out, false, nil
	}
	if err != nil {
		return out, false, err
	}
	if fingerprint != "" && stored != fingerprint {
		return out, false, ErrConflict
	}
	err = json.Unmarshal(raw, &out)
	return out, err == nil, err
}

func (m *TableManager) change(ctx context.Context, op, id string, extra any, round, next uint64, update RowUpdate, apply func(context.Context, *sql.Tx) error) (uint64, error) {
	if update == nil || round == 0 || id == "" {
		return 0, errInvalid
	}
	var fingerprint string
	receipt := ChangeReceipt{op, id, round, next}
	if r := m.request; r != nil {
		if r.id == "" || len(r.id) > 256 || r.params == "" {
			return 0, errInvalid
		}
		data, err := json.Marshal([]any{receipt, extra, r.params})
		if err != nil {
			return 0, err
		}
		fingerprint = digest(data)
	}
	status, err := m.db.Transaction(ctx, m.queue, true, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		if r := m.request; r != nil {
			// 同一唯一键上的并发 INSERT 会等待首个请求提交或回滚。
			name := m.db.Schema + ".management_receipts"
			key := txqueue.Key(m.queue.Pool)
			var inserted bool
			err := tx.QueryRowContext(ctx, "INSERT INTO "+name+"(pool,request_id,fingerprint,receipt) SELECT $1,$2,$3,$4::jsonb FROM "+m.db.Schema+".queue_identity WHERE scope=$5 ON CONFLICT DO NOTHING RETURNING true", key, r.id, fingerprint, txqueue.Key(receipt), m.queue.Scope).Scan(&inserted)
			if errors.Is(err, sql.ErrNoRows) {
				var old string
				if err = tx.QueryRowContext(ctx, "SELECT fingerprint FROM "+name+" WHERE pool=$1 AND request_id=$2 AND EXISTS(SELECT 1 FROM "+m.db.Schema+".queue_identity WHERE scope=$3)", key, r.id, m.queue.Scope).Scan(&old); err != nil {
					return false, err
				}
				if old != fingerprint {
					return false, &ManagementConflict{Round: round, Reason: "request_mismatch"}
				}
				return false, nil
			}
			if err != nil {
				return false, err
			}
		}
		if err := apply(ctx, tx); err != nil {
			return false, err
		}
		res, err := update(ctx, tx)
		if err != nil {
			return true, err
		}
		if res == nil {
			return true, errInvalid
		}
		n, err := res.RowsAffected()
		if err != nil {
			return true, err
		}
		if n != 1 {
			return true, &ManagementConflict{Round: round, Reason: "row_mismatch"}
		}
		return true, nil
	})
	if status == txqueue.Uncertain {
		// 只读查证，绝不重放回调。请求标识或指纹不一致不能推断已成功。
		if m.request != nil && ctx.Err() == nil {
			if got, ok, readErr := m.receipt(ctx, m.request.id, fingerprint); readErr == nil && ok && got == receipt {
				return next, nil
			}
		}
		return 0, errors.Join(ErrCommitUnknown, err)
	}
	if err != nil {
		return 0, err
	}
	return next, nil
}

// Cancel 同事务记录取消意图和业务状态。返回原轮次，仍需按需等待在途执行收尾。
func (m *TableManager) Cancel(ctx context.Context, id string, round uint64, update RowUpdate) (uint64, error) {
	return m.change(ctx, "cancel", id, nil, round, round, update, func(ctx context.Context, tx *sql.Tx) error { return m.CancelTx(ctx, tx, id, round) })
}

// Restart 重开未执行、退避、失败或取消的任务，返回已提交的新轮次。
func (m *TableManager) Restart(ctx context.Context, id string, round uint64, update RowUpdate) (uint64, error) {
	return m.change(ctx, "restart", id, nil, round, round+1, update, func(ctx context.Context, tx *sql.Tx) error { return m.RestartTx(ctx, tx, id, round) })
}

// Retry 只重开已失败或取消的任务，返回已提交的新轮次。
func (m *TableManager) Retry(ctx context.Context, id string, round uint64, update RowUpdate) (uint64, error) {
	return m.change(ctx, "retry", id, nil, round, round+1, update, func(ctx context.Context, tx *sql.Tx) error { return m.RetryTx(ctx, tx, id, round) })
}

// Reschedule 修改退避和业务条件，不重置预算，返回原轮次。
func (m *TableManager) Reschedule(ctx context.Context, id string, round uint64, at time.Time, update RowUpdate) (uint64, error) {
	return m.change(ctx, "reschedule", id, at.UTC(), round, round, update, func(ctx context.Context, tx *sql.Tx) error { return m.RescheduleTx(ctx, tx, id, round, at) })
}

// Adopt 接管首轮任务，返回 1。重复操作时业务回调也应幂等。
func (m *TableManager) Adopt(ctx context.Context, id string, prior PriorState, update RowUpdate) (uint64, error) {
	prior.RetryAt = prior.RetryAt.UTC()
	return m.change(ctx, "adopt", id, prior, 1, 1, update, func(ctx context.Context, tx *sql.Tx) error { return m.AdoptTx(ctx, tx, id, prior) })
}
