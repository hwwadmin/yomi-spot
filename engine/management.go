package engine

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

// Management 在宿主授权后调用。暂停伸缩仍需处理到期、抢占和已登记操作。
// Preview 展示解除伸缩暂停后的计划，仅试算，不触发维护、指令、恢复通知或云写入。
type Management interface {
	Inspect(context.Context, protocol.Pool) (PoolView, error)
	Preview(context.Context, protocol.Pool) (Plan, error)
	// SetMaintenance 一次持久化两个开关。false 明确恢复两项，按正常自检重新授权。
	SetMaintenance(context.Context, protocol.Pool, bool) error
	// SetResidentMaintenance 按常驻 ID 持久停领或解除维护，包括离线成员和新进程。
	SetResidentMaintenance(context.Context, protocol.Pool, string, bool) error
	// NodeHistory 按创建顺序从新到旧查询已结束节点。before 为空从最新开始。
	NodeHistory(ctx context.Context, pool protocol.Pool, before string, limit int) (NodePage, error)
	// SetIntent 仅选择当前会话。池级维护请使用 SetClaimsPaused。
	SetIntent(context.Context, Target, protocol.Intent) error
	SetScalingPaused(context.Context, protocol.Pool, bool) error
	// SetClaimsPaused 也作用于未来注册的 Worker，不中断已领取的执行。
	SetClaimsPaused(context.Context, protocol.Pool, bool) error
	// RequestRecycle 受理在线节点的排空和回收。通过 Inspect 查询最终释放状态。
	RequestRecycle(context.Context, RecycleRequest) error
	// Recycle 用于已排空的节点和人工处理受阻的终止操作。
	Recycle(context.Context, RecycleRequest) error
}

// Target 可选全池、单一来源或该来源下的某个进程。指定 WorkerID 时必须指定来源。
type Target struct {
	Pool     protocol.Pool
	Source   protocol.Source
	WorkerID string
}

// RecycleRequest 仅面向已核实归属的竞价节点，调用前需再次匹配原实例。
type RecycleRequest struct {
	Owner    provider.Owner
	Instance protocol.InstanceID
}

// PoolView 也列出已登记但未上线的常驻成员。队列归属、操作标识和修订号
// 来自同一份运行快照，供宿主在切换前核对及在响应丢失后查证。
type PoolView struct {
	Pool             protocol.Pool
	QueueScope       protocol.QueueScope
	QueueOperationID string
	Revision         uint64
	ObservedAt       time.Time
	ScalingPaused    bool
	ClaimsPaused     bool
	Workers          []WorkerView
	Nodes            []NodeView // 所有未结束节点和最近创建的至多 16 个已结束节点。
	MetricsOmitted   bool       // HTTP 响应超出消息上限时只省略指标，保留控制事实。
	EndedNodes       int        // 全部已结束节点数，更多记录通过 NodeHistory 查询。
	Capacity         Capacity
	Blockers         []string
}

type NodePage struct {
	Nodes []NodeView
	Next  string // 非空时作为下一页的 before。
}

// NodeView 单独列出竞价资源，尚未注册或已离线的实例也能跟踪到确认释放。
type NodeView struct {
	TerminationAttempts int
	RetryAt             time.Time
	NeedsAttention      bool // 自动回收受阻，排查原因后可在 RetryAt 到达后手工 Recycle。
	Owner               provider.Owner
	Instance            *protocol.InstanceID
	Phase               state.NodePhase
	Observed            provider.InstanceState
	ObservedAt          time.Time
	ReservedSlots       int
	ReservedAt, EndedAt time.Time
	AnomalyCode         string
	Deployment          *deploy.Report // 仅包含宿主实际报告的启动进度。
}

// WorkerView 的 Session 为空时表示没有当前有效会话。
type WorkerView struct {
	Maintenance     bool // 此常驻身份是否处于持久维护，独立于池开关和临时命令。
	Worker          protocol.WorkerID
	Session         *protocol.Session
	Build           protocol.Build
	Intent          protocol.Intent
	Phase           protocol.Phase
	LastHeartbeatAt time.Time
	Metrics         []protocol.Metric // 最近一次非空采集，最多 16 项。仅在当前会话内保留。
	MetricsAt       time.Time
	Applied         protocol.Acknowledgement
	ClaimMode       protocol.ClaimMode
	// 仅显示授权是否已对齐，不展示领取凭据和连接参数。
	AdmissionReady bool
	ReadySlots     int
	FreeSlots      int
	Quota          int
	Occupied       protocol.Occupancy
	ReasonCode     string
}

// Capacity 分开表示需求、就绪、仅收尾、在途和采购占位。需求未知时不提供推算值。
type Capacity struct {
	PausedResidentSlots, PausedSpotSlots    int // 已暂停的在线容量，未计入可用槽。
	ResidentRegistered                      int
	ResidentReady                           int
	ResidentSlots                           int
	ResidentFree                            int
	SpotReady                               int
	SpotSlots                               int
	SpotOccupied                            int
	PendingSlots                            int
	AllocatedSpotNodes                      int
	MaxSpotNodes                            int
	PurchasesLastHour, MaxPurchasesPerHour  int // 按采购操作去重。小时上限为零表示未设置。
	UnconfirmedCreates, TerminationsPending int // 均计入采购占位，收到释放证明后才退出。
	RecoveryPending                         int // 尚未确认投递的执行权恢复通知。
	Estimate                                *Estimate
}

// Estimate 对应同一采样时点。保底仅影响可调度目标，不提高竞价执行额度。
// 异构池按路由匹配后再汇总。保底产生的额外空槽不计入 MissingByRoute。
type Estimate struct {
	DemandSlots    int
	FinishingSlots int
	TargetSlots    int
	SpotQuota      int
	MissingSlots   int
	RouteQuotas    []protocol.RouteUsage
	MissingByRoute []protocol.RouteUsage
}

// Plan 列出试算所用的快照版本与拟议动作，不携带可直接重放的云请求。
type Plan struct {
	ClaimsPaused, ScalingPaused bool
	SampleID                    string // 与容量试算使用的本次需求样本对应。
	Pool                        protocol.Pool
	Revision                    uint64
	AsOf                        time.Time
	Capacity                    Capacity
	Purchases                   []Purchase
	Actions                     []Action
	Blockers                    []string
}

// Purchase 表示对一类候选的建议采购量。
type Purchase struct {
	Scope        provider.Scope
	CandidateKey string
	Count        int
}

// Action 给出针对特定会话的目标状态和并发额度。
type Action struct {
	RouteQuotas []protocol.RouteUsage
	Session     protocol.Session
	Intent      protocol.Intent
	Quota       int
	ReasonCode  string
}
