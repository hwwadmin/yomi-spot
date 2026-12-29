package task

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// DemandSource 必须能在零 Worker 时只读采样。采样失败、过期或关联错误不能当作零需求。
type DemandSource interface {
	Scoped
	Sample(context.Context, SampleRequest) (Demand, error)
}

// SampleRequest 点名参与匹配的 Members（含常驻），Candidates 是其中待试排的子集。
// Finishing 仅含已确认停领的会话，与 Members 互斥。不能把候选占用累加到成员占用。
// SampleID 由引擎为本轮分配。会话代次或停领状态变更后需重新采样。
type SampleRequest struct {
	Queue      protocol.QueueRef
	SampleID   string
	Members    []protocol.Session
	Candidates []protocol.Session
	Finishing  []protocol.Session
}

// Demand 从实际读取范围返回 Queue，并回显 SampleID。任一不匹配都应丢弃。
// 总量、分组与会话占用必须来自同一份一致快照。
// TargetSlots 仅适合兼容性一致的整池估算，不能和分组目标同时提供。
// Included 只返回点名会话按路由已经计入需求的执行。已确认停领后才能按路由扣除。
// 缺失的收尾量不能用心跳或另一次查询补齐。点名会话已知零占用要显式给空切片。
type Demand struct {
	Queue       protocol.QueueRef
	SampleID    string
	SampledAt   time.Time
	ValidUntil  time.Time
	Groups      []GroupDemand
	TargetSlots *int
	Included    UsageBySession
}

// GroupDemand 已排除未到期重试，同一预取或在途执行只计一次。
type GroupDemand struct {
	Route         protocol.Route
	Ready         int64
	ReadyWeight   int64 // 可选的就绪任务权重之和，零表示按条数计算。
	InFlight      int64
	TargetSlots   *int // 可选的路由需求，含有效在途。nil 由 SDK 根据原始数量换算。
	OldestReadyAt time.Time
}
