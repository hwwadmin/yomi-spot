package task

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// DecideFunc 是 SDK 绑定到本次领取的纯分配判断。它已绑定请求会话、权限、路由和本次上限。
// 严格模式下，适配器在自己的分配事务内读取事实并调用，禁止使用心跳或调度采样代替。
// 依次核对实际队列、池、控制权代次、完整会话、条目版本、指令、期限和路由权限，
// 再按最新有效授权与占用计算额度。仅在本地分配边界使用，不序列化或访问存储。
// 错误、未识别的裁决或事实变化均不得分配。决策不可缓存、跨事务复用或交给业务处理器。
type DecideFunc func(DispatchFacts) (DispatchPlan, error)

// DispatchFacts 是同一事务、同一时点的事实，不要求任务源预先计算常驻空槽和竞价余额。
// Version 是本次读集的非鉴权标识，覆盖授权、队列顺序、占用和预留。锁定或条件写入
// 必须保护整个读集。Complete 要求覆盖竞争同一槽位的全部路由、有效占用及进展。
// 分页必须保持相同读集。没有完整覆盖证明时不得依据第一页分配或判定常驻超时。
// 唯一单路由的单份领取可将就绪数饱和到有效常驻总额度加一，超出部分
// 既不改变常驻匹配也不改变本次可选范围。复核新旧授权时取二者上限的较大值。
// 该约定不适用于需求采样或预取。
// 仅当已验证同构单来源且总额度覆盖所有授权及遗留占用时，可投影到不共享额度的当前会话。
// 此时 Allocation 和 Occupied 同时缩小，仍须在原授权事务边界内保护会话额度与任务唯一性。
// 首次安装授权时 Allocation 仅有实际 Queue，ID 为零，禁止据此新增领取。
type DispatchFacts struct {
	Version      string
	At           time.Time
	Complete     bool
	Allocation   Allocation
	Ready        []ReadyRange
	Occupied     UsageBySession
	Progress     []ResidentProgress
	Reservations []Reservation
}

// ReadyRange 是按业务领取顺序排列的一段连续、同路由可领任务。相同路由可多次出现。
// 不传任务载荷，适配器保留实际行与段内顺序的对应关系。
type ReadyRange struct {
	Route protocol.Route
	Count int64
}

// UsageBySession 只统计队列中实际持有的执行，按完整会话及路由汇总，一次执行占一槽。
// 包括已入账的预取、旧授权下仍持有的工作。终结后即移除，不同步本地待查证阶段。
// 缺键或 nil 表示未知，非 nil 空切片表示已核实为零。路由不得重复。
type UsageBySession map[protocol.Session][]protocol.RouteUsage

// ResidentProgress 是队列确认的实际领取进展，无需 Worker 额外上报。
// 成功新增领取才递增。重放、心跳、空轮询和续期不更新。新会话重新计数。
// 对有资格参与预留的会话和路由显式给出零值，缺失时不能判定无响应。
type ResidentProgress struct {
	Session  protocol.Session
	Route    protocol.Route
	Sequence uint64
}

// Reservation 记录匹配积压首次等待常驻空槽的时间。心跳、重复轮询和普通续期
// 不重置期限。到期后保留失联事实，直到旧资格被撤销或重新核验。
type Reservation struct {
	Session  protocol.Session
	Route    protocol.Route
	Slots    int
	Sequence uint64 // 首次等待时的领取进展，用于撤销前条件复核。
	Since    time.Time
	Deadline time.Time
}

// DispatchPlan 仅对原事实版本有效。SDK 先为兼容常驻空槽保护靠前的任务，共享槽只用一次。
// 预留、领取、采购与试排共用 SDK 内部的匹配规则，异构组不得借用其他路由的额度。
// 竞价新增数还受剩余可领量、整池额度减有效占用、单机会话与各类型上限共同约束。
// Ranges 是唯一可领取范围，总数不得超过 Limit，普通 Claim 最多一份。
// NextReservations 非 nil 时替换完整预留，空切片表示清空。即使仅为常驻保护任务也可更新。
// 返回错误、事实不全、授权无效或版本冲突时不得改写预留和占用。
// 适配器在同一事务内复核时效、记录预留、占有任务并扣减额度。冲突后须重读重判。
type DispatchPlan struct {
	ValidUntil       time.Time // 本次决定可提交的最晚时间，不能延长授权或领取许可。
	Version          string
	Reason           DispatchReason
	Limit            int
	Ranges           []PickRange
	NextReservations []Reservation
}

// PickRange 按 Ready 切片下标及段内偏移定位可领取任务，均从零开始。
type PickRange struct {
	RangeIndex int
	Offset     int64
	Count      int
}

// DispatchReason 只解释本次分配判断，实际领取是否提交由 ClaimResult 表达。
// 只有 DispatchAllowed 可以返回非空领取范围。
type DispatchReason string

const (
	DispatchAllowed    DispatchReason = "allowed"
	NoMatchingWork     DispatchReason = "no_matching_work"
	CandidateFinalized DispatchReason = "candidate_finalized" // 候选在领取事务内终结，未授予执行权。
	ResidentReserved   DispatchReason = "resident_reserved"
	SpotQuotaFull      DispatchReason = "spot_quota_full"
	SessionFull        DispatchReason = "session_full"
	GrantInvalid       DispatchReason = "grant_invalid"
	FactsIncomplete    DispatchReason = "facts_incomplete"
)
