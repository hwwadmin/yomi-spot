package task

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// TypedClient 固定队列归属与输入输出版本。Query、Wait 和 Cancel 拒绝跨队列的引用。
// Wait 在 SDK 内有限退避查询，终态返回实际状态。上下文结束只停止等待，不发起取消。
// 旧版结果不可解码时返回实际 Type 与 ResultIncompatible，允许用原版本客户端读取。
type TypedClient[I, O any] interface {
	Queue() protocol.QueueRef
	Submit(context.Context, Request[I]) (Reference, error)
	Query(context.Context, Reference) (Status[O], error)
	Wait(context.Context, Reference) (Status[O], error)
	Cancel(context.Context, Reference) (CancelResult, error)
}

// Routing 在提交端和调度端复用，每个完整任务类型只允许一条默认路由。
// Queue 只声明一次目标，适配器必须在各自的连接上独立验证实际归属。
type Routing struct {
	Queue  protocol.QueueRef
	Routes []protocol.Route
}

// Request 按绑定命名空间、稳定任务名和业务键去重，相同键对应不同输入时报冲突。
// 仅变更输出版本不创建新任务。需要重新计算时由业务变更去重键。
// Deadline 为零表示无业务截止。不可在期限内开始的任务以 DeadlineExceeded 终结。
type Request[I any] struct {
	DedupKey    string
	Input       I
	AvailableAt time.Time
	Deadline    time.Time
}

// Reference 跨所有尝试定位同一任务，切换队列后仍归原范围。
type Reference struct {
	Queue  protocol.QueueRef
	TaskID string
}

// CancelResult 描述本次取消请求的处理结果。请求已受理不保证终态为 Canceled。
type CancelResult string

const (
	CancelAccepted        CancelResult = "accepted"
	CancelAlreadyTerminal CancelResult = "already_terminal"
	CancelUnknown         CancelResult = "unknown"
)

// Phase 只描述客户端可见的进度，适配器自行映射业务内部状态。
type Phase string

const (
	Pending       Phase = "pending"
	Running       Phase = "running"
	CancelPending Phase = "cancel_pending"
	Terminal      Phase = "terminal"
)

// ResultState 独立于任务终态。去重记录仍有效但结果已过期时返回原引用和 ResultExpired。
type ResultState string

const (
	ResultUnavailable  ResultState = "unavailable"
	ResultAvailable    ResultState = "available"
	ResultExpired      ResultState = "expired"
	ResultIncompatible ResultState = "incompatible"
)

// Status 只在 Terminal 时设置最终 Outcome，只有 ResultAvailable 时 Output 才有效。
// ResultExpired 只表示结果保留期已过，业务超时由 Cause 表达。禁止自动重提。
// Attempts 是实际授予的执行次数，含后续失租的尝试。FailureCount 只计已确认的业务失败。
// 未领取就过期时两者均可为零，RetryAt 仅在等待业务重试时有效。
type Status[O any] struct {
	Reference    Reference
	Type         protocol.TaskType
	Phase        Phase
	Attempts     int
	FailureCount int
	RetryAt      time.Time
	Cause        FailureCause
	Outcome      Outcome
	ResultState  ResultState
	Output       O
	ReasonCode   string
	Progress     *Progress
	UpdatedAt    time.Time
}
