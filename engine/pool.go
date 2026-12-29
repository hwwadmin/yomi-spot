package engine

import (
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
)

// PoolConfig 与标准队列生产者或业务表候选查询复用同一份路由。纯常驻只需路由和常驻登记，无需镜像、云客户端或部署计划。
// 移除池之前必须解除常驻绑定并完成竞价资源处置。
type PoolConfig struct {
	// StartPaused 在首次挂载时同时暂停伸缩和领取。更新已有池不改变运维状态。
	StartPaused bool
	// EndedNodeRetention 为零时保留完整历史。开启后至少保留一小时和恢复所需记录。
	EndedNodeRetention time.Duration
	Routing            task.Routing
	Residents          []Resident
	Spot               *SpotConfig
	Claims             ClaimPolicy
	Retry              RetryPolicy
	// RetryByCode 按可公开的业务错误码选择退避计划，累计失败次数仍按任务轮次计算。
	RetryByCode map[string]RetryPolicy
}

// RetryPolicy 由常驻服务在池级配置。仅适用于支持 SDK 重试安排的队列。
// MaxAttempts 含首次机会，1 表示不重试。零值采用 SDK 默认值，负值或退避范围倒置无效。
// 从 InitialBackoff 开始逐次翻倍，上限 MaxBackoff。整池授权发布 MaxAttempts-1 次间隔。
// 只有已确认的业务失败消耗预算，执行权恢复不消耗次数。
// 自行裁决重试的原生队列不能同时指定本策略。
type RetryPolicy struct {
	// Delays 显式给出每次重试前的间隔，默认长度决定预算。MaxAttempts 更大时沿用最后一个间隔。不能混用指数退避参数。
	Delays         []time.Duration
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
}

const (
	DefaultMaxAttempts    = 3
	DefaultInitialBackoff = time.Second
	DefaultMaxBackoff     = time.Minute
)

// ClaimPolicy 只表达池要求。默认单来源池使用 SingleSource，混合池使用 AtomicReservation。
// 两种 PostgreSQL 入口在单来源模式也先安装授权，混合池额外强制常驻预留。
// 来源按登记和是否启用竞价判断，不随当前在线数变化。混合池不接受 SingleSource。
// BoundedPrefetch 必须显式选择。MaxPrefetch 为零时禁止预取。
// 严格模式须核对实际领取端和授权端的范围与能力，禁止自动降级。
// ResidentResponseTimeout 限制有匹配积压但未领取的等待。ResidentCheckInterval
// 缺省使用调度周期。存在常驻的严格池即使没有 Claim、采样或授权变化也定时复核。
// 启用时须保证复核周期短于有效许可，超时撤权经任务源确认后才释放容量。
type ClaimPolicy struct {
	Mode                    protocol.ClaimMode
	MaxPrefetch             int
	ResidentResponseTimeout time.Duration
	ResidentCheckInterval   time.Duration
}

// Resident 只定义常驻进程的授权上限。未指定路由时继承池路由，登记不贡献就绪容量。
type Resident struct {
	ID        string
	Principal string
	Capacity  protocol.Capacity
}

// SpotConfig 负责竞价部署与扩缩容。FixedDemandSlots 为 nil 时要求 DemandSource。
// 显式零是固定零需求。整池固定目标仅适用于路由能力可互换的池，异构池用分组采样。
// 固定需求不推断忙时收尾占用。
type SpotConfig struct {
	Deployment       deploy.Deployment
	Scaling          ScalingPolicy
	FixedDemandSlots *int
}

// PoolDependencies 按角色装配。Queue 中每项启用的能力均须核对实际范围。
// 缩减处理能力须提供 ReleaseCheck 核实仍允许提交的版本。
// 队列未终结版本优先取 Queue.Compatibility，缺少该能力时由发布方补齐。
type PoolDependencies struct {
	Queue        task.Scheduler
	Providers    []ProviderBinding
	ReleaseCheck *deploy.Compatibility
}

// ProviderBinding 将候选与已初始化适配器绑定，范围只在 Profile 中指定一次。
// 仍有受管资源时必须保留对应范围的观测和退还能力。
type ProviderBinding struct {
	Profile    provider.Profile
	Workloads  map[string]CandidateWorkload
	Provider   provider.Provider
	ValidUntil time.Time
}

// CandidateWorkload 按同一个 Profile 内的候选 Key 绑定实际工作能力。
// 总槽位只取 Candidate.Slots。路由须同时符合池路由、部署制品、资源和类型上限。
// 仅可互换的同构候选可省略映射并继承池路由。异构池缺少覆盖或键有歧义时拒绝启用。
// 这些映射只在引擎内存中使用，不传给云平台。
type CandidateWorkload struct {
	Routes     []protocol.Route
	TypeLimits []protocol.TypeLimit
}
