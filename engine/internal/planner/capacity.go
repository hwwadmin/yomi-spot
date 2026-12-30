package planner

import (
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
)

// Planner 的输入只有快照与约束，试算和调度共用此契约。
type Planner interface {
	Plan(Input) Decision
}

// Input 由外层核对观测时点、可用预算、确认窗口与候选兼容性后组装。
// 缺少完整观测时不得将空列表视为零需求或零常驻。
type Input struct {
	At             time.Time
	Complete       bool
	Demand         task.Demand
	BacklogPerSlot int // 直接使用本次 Demand.TargetSlots 或从同一份分组估算。
	MinSlots       int
	MinSpotNodes   int
	Workers        []Member
	Pending        []Pending
	CreateBudget   int
	DrainBudget    int
	Candidates     []Candidate
	Match          matching.MatchFunc // 引擎绑定 SDK 规则，按路由计算可承接量和试排结果。
}

// Member 只统计一次共享容量，LocalUsage 只用于核实本地可用性，不能拿来扣除需求。
// 异构匹配按同一份 Included 固定各路由仍在执行的占用，只为剩余需求匹配剩余空槽。
// 关键成员的路由占用不明时冻结依赖该事实的动作，不能把未知成员当作空闲。
// 试排只读取 Input.Demand.Included 中同一会话的值。缺失时只允许已核实空闲的候选。
// 已停领会话的收尾量未知时冻结依赖该数值的扩缩容。试排值不得提前算入真实收尾量。
type Member struct {
	Admission       session.Admission
	LocalUsage      []protocol.RouteUsage
	IdleVerified    bool
	IdleSince       time.Time // 控制端核实的连续空闲起点，用于回收窗口。
	DrainEligible   bool
	RecycleEligible bool
}

// Candidate 是外层已按部署制品、规格与池路由核实的候选。总槽位取 Spec.Slots。
type Candidate struct {
	Scope      provider.Scope
	Spec       provider.Candidate
	Routes     []protocol.Route
	TypeLimits []protocol.TypeLimit
}

// Pending 是一台尚未就绪的采购占位。未知能力仍占台数，不能抵扣任何路由。
// 只能用已核实的原绑定匹配，不得用同名新模板推断。
type Pending struct {
	NodeID   string
	Capacity *protocol.Capacity
}

// Decision 把就绪目标、竞价执行额度和实际购机缺口分开。
// 只有已确认停领的收尾占用可以按实际路由扣除。先匹配常驻，再匹配就绪及在途竞价。
// 每次恢复或试排均重新匹配共享槽和在途工作。没有可满足的候选时保留缺口并报告阻塞。
type Decision struct {
	SampleID        string
	DemandSlots     int
	FinishingSlots  int
	UnassignedSlots int // 仅用于单路由授权收紧，不影响扩缩容、停领或单机配额。
	TargetSlots     int
	SpotQuota       int
	MissingSlots    int
	RouteQuotas     []protocol.RouteUsage
	MissingByRoute  []protocol.RouteUsage
	Quotas          map[protocol.Session]SessionQuota
	Create          []Placement
	Resume          []protocol.Session
	Drain           []protocol.Session
	Recycle         []protocol.Session
	Blockers        []string
}

// SessionQuota 同时限定本机总额及各路由份额，保留只能由特定机器承接的工作所需的槽位。
type SessionQuota struct {
	Total   int
	ByRoute []protocol.RouteUsage
}

// Placement 是单台采购建议，不包含可执行的云请求。
type Placement struct {
	Scope        provider.Scope
	CandidateKey string
}
