package pgqueue

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/task"
)

// PriorState 仅用于已停止旧消费者、清空旧执行权后的首次接管。
// Outcome 留空表示待执行，可以保留原失败次数和退避。终态仅接受失败和已取消。
type PriorState struct {
	Outcome      task.Outcome
	FailureCount int
	RetryAt      time.Time
}

// AdoptTx 在调用方事务中导入第一轮运行事实，不创建虚构的尝试记录。
// 同内容重放可接受。业务行仍由宿主在同一事务核对，冲突时须回滚整笔事务。
func (m *TableManager) AdoptTx(ctx context.Context, tx *sql.Tx, id string, prior PriorState) error {
	return m.AdoptBatchTx(ctx, tx, []Adoption{{TaskID: id, Prior: prior}})
}

// Adoption 描述一次性迁移的业务任务，不包含旧租约和执行凭据。
type Adoption struct {
	TaskID string
	Prior  PriorState
}

// AdoptBatchTx 一批只绑定和锁定一次队列。与业务迁移共用调用方的事务，出错须整批回滚。
func (m *TableManager) AdoptBatchTx(ctx context.Context, tx *sql.Tx, rows []Adoption) error {
	if tx == nil || len(rows) == 0 {
		return errInvalid
	}
	seen := make(map[string]bool, len(rows))
	for _, row := range rows {
		p := row.Prior
		if row.TaskID == "" || seen[row.TaskID] || p.FailureCount < 0 || p.Outcome != "" && (p.Outcome != task.Failed && p.Outcome != task.Canceled || !p.RetryAt.IsZero()) {
			return errInvalid
		}
		seen[row.TaskID] = true
	}
	t, err := m.db.Bind(ctx, tx, m.queue, true)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := m.adopt(ctx, t, row.TaskID, row.Prior); err != nil {
			return err
		}
	}
	return nil
}
func (m *TableManager) adopt(ctx context.Context, t *txqueue.Tx, id string, prior PriorState) error {
	j, err := t.Job(ctx, id)
	if err == nil {
		var outcome task.Outcome
		if j.Terminal != nil {
			outcome = j.Terminal.Outcome
		}
		if j.Round != 1 || j.Attempts != 0 || j.ActiveID != "" || outcome != prior.Outcome ||
			j.FailureCount != prior.FailureCount || !j.RetryAt.Equal(prior.RetryAt) || j.Cancel != (prior.Outcome == task.Canceled) {
			return ErrConflict
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	j.Reference = task.Reference{Queue: m.queue, TaskID: id}
	j.Round, j.FailureCount, j.RetryAt = 1, prior.FailureCount, prior.RetryAt.UTC()
	if prior.Outcome != "" {
		j.Cancel = prior.Outcome == task.Canceled
		complete(&j, t.At, prior.Outcome, "", "")
	}
	return t.SaveJob(ctx, j)
}

// RescheduleTx 仅调整指定轮次的 SDK 退避，零时间表示解除。不会绕过业务 ready_at、
// eligible 或截止时间。先调用本方法，再在同一事务中条件更新业务优先级和就绪时间。
func (m *TableManager) RescheduleTx(ctx context.Context, tx *sql.Tx, id string, round uint64, at time.Time) error {
	t, j, err := m.forChange(ctx, tx, id, round, true)
	if err != nil {
		return err
	}
	if j.ActiveID != "" {
		return &ManagementConflict{j.Round, "active"}
	}
	if j.Terminal != nil || j.Cancel {
		return &ManagementConflict{j.Round, "terminal"}
	}
	j.RetryAt = at.UTC()
	return t.SaveJob(ctx, j)
}

// WaitCanceled 在取消事务提交后调用。仅在指定轮已确认取消后返回成功。
// 等待期间不持有事务。超时不撤销取消请求，也不证明外部副作用已停止。
func (m *TableManager) WaitCanceled(ctx context.Context, id string, round uint64) error {
	if id == "" || round == 0 {
		return errInvalid
	}
	for delay := 20 * time.Millisecond; ; delay = min(delay*2, time.Second) {
		s, err := m.Inspect(ctx, id)
		if err != nil {
			return err
		}
		if !s.Recorded || s.Round != round || !s.CancelRequested {
			return ErrConflict
		}
		if s.Outcome == task.Canceled {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}
