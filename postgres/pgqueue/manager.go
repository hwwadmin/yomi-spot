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
	db      txqueue.DB
	queue   protocol.QueueRef
	request *managementRequest
}

type TableStatus struct {
	Status                 string // 与 task_runtime 一致。尚未登记时为空。
	Recorded               bool   // 尚无 SDK 记录时，不能据此推断业务行是否存在。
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
	ReasonCode                    string
	FailureCount                  int
	RetryAt                       time.Time
	Outcome                       task.Outcome
	Cause                         task.FailureCause
}

// Duration 使用数据库记录的起止时间。仍在执行或缺少历史时间时返回零。
func (a AttemptInfo) Duration() time.Duration {
	if a.StartedAt.IsZero() || !a.EndedAt.After(a.StartedAt) {
		return 0
	}
	return a.EndedAt.Sub(a.StartedAt)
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
	return decodeAttempt(seq, raw)
}

func decodeAttempt(seq int64, raw []byte) (AttemptInfo, error) {
	var a txqueue.Attempt
	if err := json.Unmarshal(raw, &a); err != nil {
		return AttemptInfo{}, err
	}
	info := AttemptInfo{Sequence: seq, Round: max(1, a.Round), ID: a.Execution.ID, StartedAt: a.StartedAt, ExpiresAt: a.Execution.ExpiresAt, EndedAt: a.EndedAt}
	if a.End != nil {
		info.ReasonCode, info.FailureCount, info.RetryAt = a.End.ReasonCode, a.End.FailureCount, a.End.RetryAt
		info.EndReason = string(a.End.Reason)
		info.Outcome = a.End.Outcome
		info.Cause = a.End.Cause
	}
	return info, nil
}

func (m *TableManager) Inspect(ctx context.Context, id string) (TableStatus, error) {
	items, err := m.InspectMany(ctx, []string{id})
	return items[id], err
}

// InspectMany 在同一只读快照中合并一页任务与有效执行权。尚未接管的 ID 返回 Recorded=false。
// 单次最多 1000 个 ID，重复 ID 合并。业务状态、优先级和就绪条件仍由宿主提供。
func (m *TableManager) InspectMany(ctx context.Context, ids []string) (map[string]TableStatus, error) {
	if len(ids) > 1000 {
		return nil, errInvalid
	}
	out := make(map[string]TableStatus, len(ids))
	for _, id := range ids {
		if id == "" {
			return nil, errInvalid
		}
		out[id] = TableStatus{Round: 1}
	}
	if len(ids) == 0 {
		return out, nil
	}
	data, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	_, err = m.db.Run(ctx, m.queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		for id := range out {
			out[id] = TableStatus{Round: 1}
		}
		rows, err := t.QueryContext(ctx, "SELECT j.task_id,j.data,a.seq,a.data FROM "+t.Schema+`.jobs j
 LEFT JOIN `+t.Schema+`.attempts a ON a.pool=j.pool AND a.task_id=j.task_id AND a.active
 WHERE j.pool=$1 AND j.task_id IN (SELECT jsonb_array_elements_text($2::jsonb))`, t.Key, string(data))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			var data, raw []byte
			var seq sql.NullInt64
			if err := rows.Scan(&id, &data, &seq, &raw); err != nil {
				return err
			}
			var j txqueue.Job
			if err := json.Unmarshal(data, &j); err != nil {
				return err
			}
			status := TableStatus{Recorded: true, Round: max(1, j.Round), Attempts: j.Attempts, FailureCount: j.FailureCount, Progress: j.Progress, RetryAt: j.RetryAt, UpdatedAt: j.UpdatedAt, CancelRequested: j.Cancel}
			if j.Terminal != nil {
				status.Outcome, status.Cause, status.ReasonCode = j.Terminal.Outcome, j.Terminal.Cause, j.Terminal.ReasonCode
			}
			if seq.Valid != (j.ActiveID != "") {
				return ErrConflict
			}
			if seq.Valid {
				a, err := decodeAttempt(seq.Int64, raw)
				if err != nil {
					return err
				}
				if a.ID.AttemptID != j.ActiveID || a.ID.TaskID != id || a.Round != status.Round {
					return ErrConflict
				}
				if t.At.Before(a.ExpiresAt) {
					status.Active = &a
				}
			}
			status.Status = status.runtimeStatus(seq.Valid, t.At)
			if seq.Valid && status.Active == nil {
				status.Progress = nil
			}
			out[id] = status
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s TableStatus) runtimeStatus(hasAttempt bool, at time.Time) string {
	switch {
	case s.Outcome != "":
		return string(s.Outcome)
	case s.CancelRequested:
		return "cancel_pending"
	case s.Active != nil:
		return "running"
	case hasAttempt:
		return "reclaim_pending"
	case s.RetryAt.After(at):
		return "backoff"
	default:
		return "pending"
	}
}

// Running 按执行序号倒序列出仍持有执行权的尝试，含取消收尾。before 与 History 相同。
func (m *TableManager) Running(ctx context.Context, before int64, limit int) ([]AttemptInfo, error) {
	return m.attempts(ctx, "", nil, before, limit)
}

// History 按尝试序号倒序，before 为零取最新页，后续传上一页末条 Sequence。
// 每次已确认的失败保留当时的公开原因码、累计失败数及计划重试时间。旧记录的原因码可能为空。
func (m *TableManager) History(ctx context.Context, id string, before int64, limit int) ([]AttemptInfo, error) {
	if id == "" {
		return nil, errInvalid
	}
	return m.attempts(ctx, id, nil, before, limit)
}

// RuntimeView 返回经过校验、带 schema 的 task_runtime 视图名。
// 宿主关联时还须绑定队列范围、命名空间、池名与任务 ID。
func (m *TableManager) RuntimeView() string { return m.db.Schema + ".task_runtime" }

// RunningByWorker 在分页前按完整 Worker 身份过滤，不泄露执行令牌。
func (m *TableManager) RunningByWorker(ctx context.Context, workers []protocol.WorkerID, before int64, limit int) ([]AttemptInfo, error) {
	if len(workers) == 0 {
		return nil, errInvalid
	}
	for _, w := range workers {
		if w.Pool != m.queue.Pool || w.ID == "" || w.Source != protocol.Resident && w.Source != protocol.Spot {
			return nil, errInvalid
		}
	}
	return m.attempts(ctx, "", workers, before, limit)
}

func (m *TableManager) attempts(ctx context.Context, id string, workers []protocol.WorkerID, before int64, limit int) ([]AttemptInfo, error) {
	if before < 0 || limit < 1 || limit > 200 {
		return nil, errInvalid
	}
	var list []AttemptInfo
	_, err := m.db.Run(ctx, m.queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		list = nil
		filter, arg := "task_id=$2", any(id)
		if id == "" {
			filter, arg = "active AND (data #>> '{Execution,ExpiresAt}')::timestamptz > $2", t.At
		}
		args := []any{t.Key, arg, before, limit}
		if len(workers) > 0 {
			filter += " AND data#>'{Execution,ID,Session,Worker}' IN (SELECT jsonb_array_elements($5::jsonb))"
			args = append(args, txqueue.Key(workers))
		}
		rows, err := t.QueryContext(ctx, "SELECT seq,data FROM "+t.Schema+".attempts WHERE pool=$1 AND "+filter+" AND ($3::bigint=0 OR seq<$3) ORDER BY seq DESC LIMIT $4", args...)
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
	t, j, err := m.forChange(ctx, tx, id, round, true)
	if err != nil {
		return err
	}
	if j.Cancel {
		return nil
	}
	if j.Terminal != nil {
		return &ManagementConflict{j.Round, "terminal"}
	}
	j.Cancel = true
	if j.ActiveID == "" {
		complete(&j, t.At, task.Canceled, "", "")
	}
	return t.SaveJob(ctx, j)
}

// RetryTx 仅重开已失败或已取消的指定轮次。
func (m *TableManager) RetryTx(ctx context.Context, tx *sql.Tx, id string, round uint64) error {
	return m.restart(ctx, tx, id, round, false)
}

// RestartTx 重开待执行、退避、失败或已取消任务。未登记按隐式第一轮处理。
// 成功后轮次为 round+1。先调用本方法，再在同一事务核对并恢复原行，零行或失败须整体回滚。
// 新一轮首次领取时重新取得预算。旧尝试及原请求决定保持可查。
func (m *TableManager) RestartTx(ctx context.Context, tx *sql.Tx, id string, round uint64) error {
	return m.restart(ctx, tx, id, round, true)
}

func (m *TableManager) restart(ctx context.Context, tx *sql.Tx, id string, round uint64, allowPending bool) error {
	t, j, err := m.forChange(ctx, tx, id, round, allowPending)
	if err != nil {
		return err
	}
	switch {
	case j.ActiveID != "":
		return &ManagementConflict{j.Round, "active"}
	case round == ^uint64(0):
		return &ManagementConflict{j.Round, "round_overflow"}
	case j.Terminal == nil && (!allowPending || j.Cancel):
		return &ManagementConflict{j.Round, "not_restartable"}
	case j.Terminal != nil && j.Terminal.Outcome != task.Failed && j.Terminal.Outcome != task.Canceled:
		return &ManagementConflict{j.Round, "terminal"}
	}
	return t.SaveJob(ctx, txqueue.Job{TaskRecord: txqueue.TaskRecord{Reference: j.Reference, Round: round + 1}})
}

// ManagementConflict 返回锁内判定的当前轮次和拒绝原因。未登记时 Round 为 0。
type ManagementConflict struct {
	Round  uint64
	Reason string
}

func (e *ManagementConflict) Error() string { return "pgqueue: " + e.Reason }
func (e *ManagementConflict) Unwrap() error { return ErrConflict }

// 与领取使用相同的池锁顺序。未登记行仅允许在第一轮创建管理记录。
func (m *TableManager) forChange(ctx context.Context, tx *sql.Tx, id string, round uint64, allowCreate bool) (*txqueue.Tx, txqueue.Job, error) {
	if tx == nil || id == "" || round == 0 {
		return nil, txqueue.Job{}, errInvalid
	}
	t, err := m.db.Bind(ctx, tx, m.queue, true)
	if err != nil {
		return nil, txqueue.Job{}, err
	}
	j, err := t.Job(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		if !allowCreate || round != 1 {
			return nil, j, &ManagementConflict{0, "unrecorded"}
		}
		j.Reference = task.Reference{Queue: m.queue, TaskID: id}
	} else if err != nil {
		return nil, j, err
	}
	j.Round = max(1, j.Round)
	if round != j.Round {
		return nil, j, &ManagementConflict{j.Round, "stale_round"}
	}
	return t, j, nil
}
