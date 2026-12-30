package task

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// OccupancyReader 按会话所属的范围与池核对外部占用。范围不符或查询不完整返回错误。
type OccupancyReader interface {
	Scoped
	Active(context.Context, protocol.Session) ([]ExecutionID, error)
}

// Recovery 可在会话失效后加速归还。按通知 ID 去重，只处理仍归属旧会话的执行。
type Recovery interface {
	Scoped
	Recover(context.Context, Invalidation) error
}

// Invalidation 以 Session.Scope 和所属池核对目标，禁止向新范围转投旧通知。
type Invalidation struct {
	NotificationID string
	Session        protocol.Session
	ReasonCode     string
}

// Maintainer 由常驻服务按池定期驱动，零 Worker 也运行。limit 限制每批处理量。
// 先核实执行权，回收失效尝试，对已到期或确定来不及执行的任务写终态。
// 覆盖未领、延迟、退避和依赖未满足的工作。有效尝试禁止被维护事务并行终结。
// 单项失败不得跳过查证或长期阻塞其余工作。只读采样与 Preview 不触发维护。
type Maintainer interface {
	Scoped
	Maintain(ctx context.Context, queue protocol.QueueRef, limit int) (MaintenanceReport, error)
}

// MaintenanceReport 只统计本批已确认的状态变化。重复处理原决定不再计数。
type MaintenanceReport struct {
	PrunedClaims  int // 已超过查证保护期的未分配请求。
	PrunedResults int // 已清空的过期结果正文，保留终态和提交证据。
	Reclaimed     int // 收回的执行尝试数，未消耗业务失败预算。
	Expired       int // 确认过期终结的逻辑任务数。
}
