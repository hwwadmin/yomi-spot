package state

import (
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
)

// NodePhase 是受管竞价资源的最后可信阶段。观察异常单独记录。
type NodePhase string

const (
	Reserved    NodePhase = "reserved"
	Creating    NodePhase = "creating"
	Deploying   NodePhase = "deploying"
	Ready       NodePhase = "ready"
	Draining    NodePhase = "draining"
	Terminating NodePhase = "terminating"
	Ended       NodePhase = "ended"
)

// Node 从预留起占用采购名额，到明确结束才释放。常驻进程不生成该记录。
type Node struct {
	Owner          provider.Owner
	Scope          provider.Scope
	Instance       *protocol.InstanceID
	ReservedSlots  int
	CandidateKey   string // 创建占位时的候选标识，不能据此重建能力映射或创建参数。
	CapacityID     string // 创建时槽位与可承接路由的摘要，只用于重启后核对宿主重新注入的能力。
	Phase          NodePhase
	Observed       provider.InstanceState
	ObservedAt     time.Time
	AnomalyCode    string
	RecheckAt      time.Time
	ReservedAt     time.Time
	CreatedAt      time.Time
	ReadyAt        time.Time
	DrainStartedAt time.Time
	EndedAt        time.Time
	Deployment     *deploy.Report
}

// Session 仅记录核验结果及进程事实。重启后仍须重新核实授权和许可。
type Session struct {
	ID                protocol.Session
	Build             protocol.Build
	Phase             protocol.Phase
	RequestedIntent   protocol.Intent // 显式管理命令，接管恢复时保留停领要求。
	HeartbeatSequence uint64
	LastHeartbeatAt   time.Time
	PermitExpiresAt   time.Time
	CommandVersion    uint64
	// 会话范围来自实际激活记录。只保留授权版本，不持久化权限配置。
	GrantVersion  protocol.AllocationID
	DrainVersion  uint64
	Applied       protocol.Acknowledgement
	Occupied      protocol.Occupancy
	DepartedAt    time.Time // 正常离开后不再允许同一会话恢复，云端结束仍可补发失效通知。
	InvalidatedAt time.Time
}

// OperationKind 表示控制端在云调用前登记的操作类型。
type OperationKind string

const (
	Create    OperationKind = "create"
	Terminate OperationKind = "terminate"
)

// Operation 保留幂等标识与进展，不保存请求正文。未取得调用结果时 Status 为空。
type Operation struct {
	ID string
	// 仅记录已发起创建的非敏感部署标识。缺失时等待实际制品证据，不能由新配置补齐。
	LaunchedDeploymentID string
	Kind                 OperationKind
	NodeID               string
	Target               *protocol.InstanceID
	IdempotencyKey       string
	Status               provider.OperationStatus
	Failure              provider.FailureKind
	RequestID            string
	Attempts             int
	RegisteredAt         time.Time
	UpdatedAt            time.Time
	RetryAt              time.Time
	CompletedAt          time.Time
}

// ScalingHistory 只保留实际采样与动作时间，冷却和确认阈值由宿主重新注入。
type ScalingHistory struct {
	LastSampleAt   time.Time
	DeficitSince   time.Time
	DeficitSamples int
	SurplusSince   time.Time
	SurplusSamples int
	LastScaleOutAt time.Time
	LastScaleInAt  time.Time
}

// Purchase 是按创建操作唯一计数的采购事实，供重启后核算频率。
type Purchase struct {
	OperationID string
	At          time.Time
}

// Notification 是待发送或已确认的失效会话通知，独立于资源释放进度。
type Notification struct {
	ID          string
	Session     protocol.Session
	ReasonCode  string
	Attempts    int
	RetryAt     time.Time
	DeliveredAt time.Time
}

// Event 仅追加可公开的状态变化及关联标识。
type Event struct {
	ID          string
	At          time.Time
	NodeID      string
	SessionID   string
	OperationID string
	RequestID   string
	Code        string
}
