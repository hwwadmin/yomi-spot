package task

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Scoped 报告适配器已核实的实际分配范围。不能用请求中自报的标识代替。
// 同一适配器只实现一次，装配时所有启用的控制能力必须与 Routing.Queue.Scope 一致。
type Scoped interface {
	Scope() protocol.QueueScope
}

// Scheduler 是同一分配范围内的控制端能力。只填写需要的项。
// 固定需求可省略 Demand，严格模式必须有 Admission。跨范围组合须在采样或写入前拒绝。
// UsesRetryPlan 表示由队列兑现控制端的重试安排。启用须有 Admission，单来源也须先
// 安装有效授权。两种 PostgreSQL 入口均启用，原生队列默认沿用自己的规则。
type Scheduler struct {
	UsesRetryPlan bool
	Demand        DemandSource
	Admission     Admission
	Occupancy     OccupancyReader
	Recovery      Recovery
	Maintenance   Maintainer
	Compatibility CompatibilityReader
}

// SchedulerForFunc 声明 SDK 从同一自有适配器收集其已实现能力的入口。
// 分开实现时也可以显式装配 Scheduler，不要求填充无用方法。
//
// Deprecated: 新接入直接调用 SchedulerFor。
type SchedulerForFunc func(Scoped) (Scheduler, error)

// CompatibilityReader 只核对队列内未终结工作的版本，包括延迟、待重试与可重投工作。
// 不推断生产者仍允许提交哪些版本。证据不完整时返回错误。
type CompatibilityReader interface {
	Scoped
	UnfinishedTypes(context.Context, protocol.QueueRef) ([]protocol.TaskType, error)
}
