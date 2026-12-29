package worker

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Bindings 是宿主显式提交的一次完整装配。Tasks 的实际能力由适配器报告。
// 严格模式下骨架将 SDK 分配规则绑定到每次新增领取和预取，宿主无需注入策略。
// 普通任务源显式提供 Handlers。Tasks 实现 BoundSource 时仅使用其内置处理器，
// 同时传入 Handlers 必须拒绝。注册前检查空、重复及不可执行的绑定，失败不上报 Offer。
// 路由由引擎按登记范围和兼容性匹配。
// 常驻身份无需 Guest，竞价身份必须提供 Guest。Module 可以为空。
type Bindings struct {
	Events     chan<- Event // 可选。非阻塞，通道满时丢弃，Run 返回后由宿主关闭。
	Config     Config
	Control    Control
	Tasks      task.TaskSource
	Handlers   []Binding
	Guest      Guest
	Module     Module
	ValidUntil time.Time // 零值表示无已知期限，过期后禁止继续调用失效依赖。
}

// Config 的 Pool、Source 和 Build 在一次 Run 内固定。
// ResidentID 仅常驻必填。WorkRoot 仅在某个处理器要求隔离目录时需要。
type Config struct {
	Pool           protocol.Pool
	Source         protocol.Source
	ResidentID     string
	Build          protocol.Build
	Features       []string // 本次构建实际提供的协议扩展。
	WorkRoot       string
	CreateWorkRoot bool // 显式允许为需要隔离目录的处理器创建缺失目录。
	// MinFreeBytes 非零时在就绪与心跳复查工作卷。低于阈值或查询失败只停新领取。
	MinFreeBytes uint64
	Tuning       Tuning
	Timing       Timing
}

// Tuning 是可在线整体替换的本地限制。Slots 缺省为 1，MaxPrefetch 为零时关闭预取。
// 提高上限仍需新许可，降低上限只影响后续领取。停领使用引擎指令。
type Tuning struct {
	Slots           int
	TypeLimits      []protocol.TypeLimit
	MaxPrefetch     int
	ClaimTimeout    time.Duration
	CommitTimeout   time.Duration
	CollectInterval time.Duration
	// ProgressInterval 非零时合并同一阶段的连续进度，只发送最新值。阶段变化立即报告。
	ProgressInterval time.Duration
	MaxMetrics       int
}

// 默认心跳间隔和领任务超时均应短于有效许可期，任务续期另按执行权期限判断。
const (
	DefaultHeartbeatInterval = 5 * time.Second
	DefaultClaimTimeout      = 5 * time.Second
	DefaultRenewBefore       = 10 * time.Second
)

// Timing 是可选的启动与生命周期时限。零值采用 SDK 默认值，负值无效。
// 注册时核对心跳与许可时长，有租约的任务源还需核对续期提前量。
type Timing struct {
	RegistrationTimeout  time.Duration // 一轮注册的总时限，默认 10 分钟。临时失败沿用原 BootID。
	PrepareTimeout       time.Duration
	CleanupTimeout       time.Duration
	HeartbeatInterval    time.Duration
	ControlTimeout       time.Duration
	InterruptionInterval time.Duration
	CheckTimeout         time.Duration
	RenewBefore          time.Duration
	DrainTimeout         time.Duration
	// DrainBeforeExpiry 非零时在 Bindings.ValidUntil 之前主动排空。
	// 宿主仍负责取得新凭据并重新启动。零值只执行硬截止。
	DrainBeforeExpiry time.Duration
	CollectTimeout    time.Duration
}
