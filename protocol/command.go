package protocol

import "time"

// Intent 是控制端对进程的目标状态。
type Intent string

const (
	Run   Intent = "run"
	Pause Intent = "pause"
	Drain Intent = "drain"
	Stop  Intent = "stop"
)

// Permit 仅在所属会话和指令版本内生效。严格模式或使用队列重试安排时，
// 须先确认任务源已安装本会话的授权。重试策略不随进程指令下发。
// GrantVersion 指向本条授权的签发版本，其他成员换版不使它失效。
// ReservationWindow 供骨架绑定分配判断，不得用续期延长已开始的预留。
type Permit struct {
	Mode              ClaimMode
	GrantVersion      AllocationID
	ReservationWindow time.Duration
	Allowance
}

// Allowance 限定有效容量和并发额度，预取也占额度。额度为零时可以就绪待命。
// 异构竞价会话按 RouteQuotas 分配本机额度，未列出的路由不能补领。
// 路由配额不增加总额度，降到现有占用以下时只限制新增，同构池可以省略。
type Allowance struct {
	RouteQuotas []RouteUsage
	Capacity    Capacity
	Quota       int
	MaxPrefetch int
	ExpiresAt   time.Time
}

// Command 是可重复投递的完整意图。仅 Run 可以携带许可。
// 同一会话内版本递增，旧指令不能重新开放领取入口。
type Command struct {
	Session    Session
	Version    uint64
	Intent     Intent
	Permit     *Permit
	Deadline   time.Time
	ReasonCode string
}

// Acknowledgement 分开报告指令应用、停领和排空。
// 在途未清零时可以确认停领。恢复接单须确认新的运行许可。
type Acknowledgement struct {
	Version       uint64
	ClaimsStopped bool
	Drained       bool
}
