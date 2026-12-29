package protocol

import (
	"math"
	"time"
)

// Phase 表示进程实际阶段，与云实例生命周期分开。
type Phase string

const (
	Preparing   Phase = "preparing"
	Registering Phase = "registering"
	Checking    Phase = "checking"
	Ready       Phase = "ready"
	Paused      Phase = "paused"
	Draining    Phase = "draining"
	Drained     Phase = "drained"
	Stopping    Phase = "stopping"
	Offline     Phase = "offline"
)

// Occupancy 只报告进程本地状态，待查证会阻止排空，不决定队列需求和扣额。
// 按互斥阶段统计。空轮询不占用任务槽，但停领确认需等待轮询关闭。
type Occupancy struct {
	Claiming   int
	Prefetched int
	Executing  int
	Committing int
	Releasing  int
	Unresolved int
}

// RouteUsage 按路由表达槽位数。心跳内的明细已包含在本地总占用中，不能重复累加。
type RouteUsage struct {
	Route Route
	Slots int
}

// Metric 仅传递允许公开的窗口聚合值，缺失的指标不补零。
type Metric struct {
	Name        string
	Unit        string
	Aggregation string
	From        time.Time
	Until       time.Time
	Value       float64
}

// Valid 核对指标是否可通过控制通道传输。无效采样不影响 Worker 的正常心跳。
func (v Metric) Valid() bool {
	if v.Name == "" || len(v.Name) > 64 || len(v.Unit) > 32 || len(v.Aggregation) > 32 || math.IsNaN(v.Value) || math.IsInf(v.Value, 0) {
		return false
	}
	if _, err := v.From.MarshalJSON(); err != nil {
		return false
	}
	_, err := v.Until.MarshalJSON()
	return err == nil
}

// Interruption 抢占已确认但没有明确截止时间时，Deadline 为零值。
type Interruption struct {
	ObservedAt time.Time
	Deadline   time.Time
}

// Heartbeat 的序号按会话递增。时效性由控制端以接收时间判定。
// Offer 报告最新本机能力上限，实际生效容量仍受当前许可和登记范围限制。
type Heartbeat struct {
	Session      Session
	Sequence     uint64
	Applied      Acknowledgement
	Phase        Phase
	ReasonCode   string
	Offer        Offer
	Occupied     Occupancy
	Usage        []RouteUsage
	IdleSince    time.Time
	Interruption *Interruption
	Metrics      []Metric
}

// Departure 报告本次进程退出时的剩余工作，不能代替云端释放确认。
type Departure struct {
	Session    Session
	Sequence   uint64
	Applied    Acknowledgement
	Occupied   Occupancy
	ReasonCode string
}
