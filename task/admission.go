package task

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// CapableSource 由实际领取端实现。骨架从绑定的 TaskSource 取得能力并上报，
// 不能由业务配置代填。混合池要求明确支持池指定的模式。
type CapableSource interface {
	TaskSource
	Capabilities() protocol.ClaimCapabilities
}

// Admission 只接受归属一致的整池授权。每次安装或重放均在同一事务内调用 Review。
// 即使没有 Claim 或额度变化也要周期复核。只读采样或 Preview 不得调用该写入口。
// 领取事务能看到新快照且被撤销的授权已不能新增领取后才返回成功。
// 发布结果未知时不得开放新增额度，也不能中断已经取得的任务执行权。
type Admission interface {
	Scoped
	ApplyAdmission(context.Context, AdmissionRequest) (AdmissionReceipt, error)
}

// AdmissionRequest 由引擎绑定提议、预留窗口和可选的超时撤权条件。
// IfStalled 非空时必须对照被替换的旧授权、首次等待及实际进展复核，
// 若任一条件已失效则整笔拒绝并重算。已安装同一提议时先按原版本幂等查证。
// Review 缺失时禁止写入。函数只在本地事务内使用。
type AdmissionRequest struct {
	Allocation Allocation
	IfStalled  []Reservation
	Review     ReviewFunc `json:"-"`
}

// ReviewFunc 是 SDK 的授权校验与常驻检查。拒绝错范围、旧代次、同版异内容、
// 已撤销条目复活及不兼容配额。即使没有任何领取请求也能按匹配积压建立首次等待。
// 同版重放只刷新观测和预留。续发不重置等待。进展、匹配或空槽变化时重新核对。
// 不完整、版本冲突或过期不得扩权或据此撤销。发生错误时不写入。
type ReviewFunc func(DispatchFacts) (AdmissionPlan, error)

// AdmissionPlan 仅适用于本次事务读集。Install 为 false 表示同版重放。
// Reservations 为复核后的完整集合，Stalled 为仍满足超时条件的子集。
// 超时本身不解除预留。引擎须按 IfStalled 发布更高版本，确认撤权才可补位。
type AdmissionPlan struct {
	// 无常驻停滞窗口或没有常驻参与时，允许任务源进一步证明额度可以独立核算。
	Independent  bool
	ValidUntil   time.Time // 由 SDK 绑定控制权期限和本次提议时效，存储提交前复核。
	Version      string
	Install      bool
	Reservations []Reservation
	Stalled      []Reservation
}

// AdmissionReceipt 回显实际生效的范围、版本和同一事务的复核结果。
// ReviewVersion 关联此次观测的读集，缺失或结果不明时禁止新增许可。
type AdmissionReceipt struct {
	Queue         protocol.QueueRef
	ID            protocol.AllocationID
	ObservedAt    time.Time
	ReviewVersion string
	Reservations  []Reservation
	Stalled       []Reservation
}

// Allocation 是一个队列范围内的最新完整授权。未列出的会话失去领取资格。
// 控制权易主时全部重新签发。同一代次只更新变化的 Grant，其他条目原样沿用。
// 绝不允许把撤销过的旧条目重新加入快照。所有竞价会话共享当前 SpotQuota。
// Finishing 仅列已经确认停领且额度计算已排除其收尾量的会话，与 Grants 互斥。
// 这些执行仍占用本机槽位，但不再从 SpotQuota 重复扣除。不能仅因授权消失就排除占用。
// RetryDelays 为本版授权已计算的重试间隔，依次对应第 1、2…次已确认的业务失败。
// nil 表示由原生队列自行决定，非 nil 空切片表示一次也不重试。要求控制端裁决时拒绝 nil。
// 间隔更新必须换整池版本，旧版重放不得覆盖。新任务首次领取成功时固定整份安排，
// 后续换机、执行权恢复或池换版均不重置。原始策略配置不进入任务库。
type Allocation struct {
	RetryDelays []time.Duration
	RetryByCode map[string][]time.Duration
	Queue       protocol.QueueRef
	ID          protocol.AllocationID
	SpotQuota   int
	RouteQuotas []protocol.RouteUsage // 异构池必填，缺少的路由额度为零，共同受 SpotQuota 限制。
	Grants      []Grant
	Finishing   []protocol.Session
}

// Grant 的 Version 为本条授权签发时的快照 ID。续期、升降额或更换指令必须换版。
type Grant struct {
	Session        protocol.Session
	Version        protocol.AllocationID
	CommandVersion uint64
	Allowance      protocol.Allowance
}

// Authority 只约束新增领取。严格模式按当前快照逐项核实范围、池、会话代次、
// 条目版本、指令和期限，按最新整池余额裁决。不得仅以快照修订号变化拒绝未变条目。
// ValidUntil 只能缩短授权端记录的期限。不得按调用方自报的 Mode 跳过校验。
type Authority struct {
	Session        protocol.Session
	CommandVersion uint64
	Mode           protocol.ClaimMode
	GrantVersion   protocol.AllocationID
	ValidUntil     time.Time
}

// PrefetchController 是有独立接收缓冲的来源必需的能力。零上限必须允许本地停领，
// 即使许可已失效。关闭确认前不得报告停领，剩余工作按原请求身份交回骨架。
type PrefetchController interface {
	SetPrefetch(context.Context, PrefetchLimit) ([]ClaimResult, error)
}

// PrefetchLimit 受本地空槽、有效许可和剩余额度共同约束。
type PrefetchLimit struct {
	Authority
	Routes []protocol.Route
	Limit  int
	Decide DecideFunc `json:"-"` // 严格模式新增预取使用同一分配规则，零上限只停领。
}
