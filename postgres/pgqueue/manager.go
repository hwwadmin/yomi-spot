package pgqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// TableManager 只管理已有业务表的执行记录，不读取领域输入、输出或执行凭据。
type TableManager struct {
	db    txqueue.DB
	queue protocol.QueueRef
}

type TableStatus struct {
	Recorded               bool // 尚无 SDK 记录时，不能据此推断业务行是否存在。
	Round                  uint64
	Attempts, FailureCount int
	CancelRequested        bool
	Progress               *task.Progress
	RetryAt, UpdatedAt     time.Time
	Outcome                task.Outcome
	Cause                  task.FailureCause
	ReasonCode             string
	Active                 *AttemptInfo
}

type AttemptInfo struct {
	Sequence                      int64
	Round                         uint64
	ID                            task.ExecutionID
	StartedAt, ExpiresAt, EndedAt time.Time
	EndReason                     string
	Outcome                       task.Outcome
	Cause                         task.FailureCause
}

func OpenTableManager(ctx context.Context, b Binding, q protocol.QueueRef) (*TableManager, error) {
	db, err := openDB(ctx, b, "table")
	if err != nil {
		return nil, err
	}
	if q.Scope != db.Scope || q.Pool.Namespace == "" || q.Pool.Name == "" {
		return nil, txqueue.ErrScope
	}
	return &TableManager{db: db, queue: q}, nil
}

func readAttempt(scan func(...any) error) (AttemptInfo, error) {
	var seq int64
	var raw []byte
	if err := scan(&seq, &raw); err != nil {
		return AttemptInfo{}, err
	}
	var a txqueue.Attempt
	if err := json.Unmarshal(raw, &a); err != nil {
		return AttemptInfo{}, err
	}
	info := AttemptInfo{Sequence: seq, Round: max(1, a.Round), ID: a.Execution.ID, StartedAt: a.StartedAt, ExpiresAt: a.Execution.ExpiresAt, EndedAt: a.EndedAt}
	if a.End != nil {
		info.EndReason = string(a.End.Reason)
		info.Outcome = a.End.Outcome
		info.Cause = a.End.Cause
	}
	return info, nil
}

func (m *TableManager) Inspect(ctx context.Context, id string) (TableStatus, error) {
	if id == "" {
		return TableStatus{}, errInvalid
	}
	var status TableStatus
	_, err := m.db.Run(ctx, m.queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		status = TableStatus{Round: 1}
		j, err := t.Job(ctx, id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		status = TableStatus{Recorded: true, Round: max(1, j.Round), Attempts: j.Attempts, FailureCount: j.FailureCount, Progress: j.Progress, RetryAt: j.RetryAt, UpdatedAt: j.UpdatedAt, CancelRequested: j.Cancel}
		if j.Terminal != nil {
			status.Outcome, status.Cause, status.ReasonCode = j.Terminal.Outcome, j.Terminal.Cause, j.Terminal.ReasonCode
		}
		if j.ActiveID != "" {
			a, err := readAttempt(t.QueryRowContext(ctx, "SELECT seq,data FROM "+t.Schema+".attempts WHERE pool=$1 AND task_id=$2 AND id=$3 AND active", t.Key, id, j.ActiveID).Scan)
			if err != nil {
				return err
			}
			if t.At.Before(a.ExpiresAt) {
				status.Active = &a
			}
		}
		return nil
	})
	if err != nil {
		return TableStatus{}, err
	}
	return status, nil
}

// History 按尝试序号倒序，before 为零取最新页，后续传上一页末条 Sequence。
func (m *TableManager) History(ctx context.Context, id string, before int64, limit int) ([]AttemptInfo, error) {
	if id == "" || before < 0 || limit < 1 || limit > 200 {
		return nil, errInvalid
	}
	var list []AttemptInfo
	_, err := m.db.Run(ctx, m.queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		list = nil
		rows, err := t.QueryContext(ctx, "SELECT seq,data FROM "+t.Schema+".attempts WHERE pool=$1 AND task_id=$2 AND ($3::bigint=0 OR seq<$3) ORDER BY seq DESC LIMIT $4", t.Key, id, before, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			a, err := readAttempt(rows.Scan)
			if err != nil {
				return err
			}
			list = append(list, a)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return list, nil
}

// CancelTx 在更新领域行之前调用，随后由宿主条件写入取消状态并提交同一事务。
// 仍在途的尝试先收到撤销，交回、失租或迟到提交后方可重跑。
func (m *TableManager) CancelTx(ctx context.Context, tx *sql.Tx, id string, round uint64) error {
	return m.change(ctx, tx, id, round, false)
}

// RetryTx 只重开指定轮已失败或已取消的任务，宿主负责在同一事务中恢复领域行可领状态。
func (m *TableManager) RetryTx(ctx context.Context, tx *sql.Tx, id string, round uint64) error {
	return m.change(ctx, tx, id, round, true)
}

func (m *TableManager) change(ctx context.Context, tx *sql.Tx, id string, round uint64, retry bool) error {
	if tx == nil || id == "" || round == 0 {
		return errInvalid
	}
	t, err := m.db.Bind(ctx, tx, m.queue, true)
	if err != nil {
		return err
	}
	j, err := t.Job(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		j.Reference = task.Reference{Queue: m.queue, TaskID: id}
	} else if err != nil {
		return err
	}
	j.Round = max(1, j.Round)
	if round != j.Round {
		return ErrConflict
	}
	if retry {
		if j.ActiveID != "" || j.Terminal == nil || (j.Terminal.Outcome != task.Canceled && j.Terminal.Outcome != task.Failed) || round == ^uint64(0) {
			return ErrConflict
		}
		j = txqueue.Job{TaskRecord: txqueue.TaskRecord{Reference: j.Reference, Round: round + 1}}
	} else {
		if j.Cancel {
			return nil
		}
		if j.Terminal != nil {
			return ErrConflict
		}
		j.Cancel = true
		if j.ActiveID == "" {
			complete(&j, t.At, task.Canceled, "", "")
		}
	}
	return t.SaveJob(ctx, j)
}
