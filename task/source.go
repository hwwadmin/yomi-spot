package task

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// TaskSource 是 Worker 对任务系统的最小依赖。适配器负责所有权保护、
// 未完成工作的最终恢复，以及针对同一次领取和提交的幂等处理。
// 所有模式都要按会话核对实际队列与池，包括未实现 CapableSource 的单来源拉取。
type TaskSource interface {
	Claim(context.Context, ClaimRequest) (ClaimResult, error)
	Commit(context.Context, Completion) (Decision, error)
}

// ClaimKey 由骨架生成，包含已核实的队列范围、池、会话代次和一次领取请求号。
// 授权版本不参与主键。相同身份不能用于不同的领取内容。
type ClaimKey struct {
	Session   protocol.Session
	RequestID string
}

// ClaimRequest 按实际队列、完整会话和 RequestID 唯一定位原决定。
// 先核实身份和队列归属，再查历史结果。命中时返回原结果，不再次分配或扣额。
// LookupOnly 不要求原领取许可仍有效，也不授予新执行权。即使旧授权已撤销，
// 仍能按原身份查证。原请求尚可能生效时不能返回 NotApplied。
// 只有未命中且允许新增时才检查当前授权。严格模式必须在分配事务内调用 SDK 的
// Decide，缺失时拒绝新增。LookupOnly 只需原 Session 和 RequestID，不携带 Decide。
type ClaimRequest struct {
	Authority
	RequestID  string
	Routes     []protocol.Route
	LookupOnly bool
	Decide     DecideFunc `json:"-"` // 骨架注入，单次最多一份。查证或非严格模式可为空。
}

// Decision 是任务源的权威裁决，error 仅补充调用或装载故障，不能推翻已知裁决。
// 零值、矛盾的响应或无法确定操作结果都按 Unknown 保留占位，直到查明或确认失权。
type Decision string

const (
	Applied    Decision = "applied"        // 已生效或幂等命中。
	NotApplied Decision = "not_applied"    // 已确认未生效且原请求不会迟到生效。
	Lost       Decision = "ownership_lost" // 已失权，禁止继续提交或归还。
	Unknown    Decision = "unknown"
)

// ClaimResult 回显请求 ID，预取交接也保留该 ID。Applied 必须带 Execution。
// 已领取但载荷装载失败时保留执行身份，Payload 为空，不得调用业务处理器。
// 按原执行条件归还或交由任务源恢复，未完成交接前仍计入占用。
// CandidateFinalized 仅配合 NotApplied，候选终结和未领取决定同事务提交，不进入处理器。
// 只有已核实未领取时才按 RetryAt 等待下一次新请求。
type ClaimResult struct {
	RequestID string
	Decision  Decision
	Execution *Execution
	Payload   *Payload
	Reason    DispatchReason // 已知未领取时的公开原因，不能用来推断事务是否提交。
	RetryAt   time.Time
}

// Payload 非空指针表示装载完成，允许合法的零长度输入。
type Payload struct {
	Input []byte
}

// ExecutionID 单独标识一次执行。任务重试时 TaskID 不变，AttemptID 改变。
type ExecutionID struct {
	Session   protocol.Session
	TaskID    string
	AttemptID string
}

// Execution 仅由骨架与任务源持有。Token 是不透明的领取凭据，不传给业务处理器。
// 所有权不依赖租约时 ExpiresAt 为零值，Deadline 单独限制业务执行时间。
type Execution struct {
	Attempt   int // 本轮实际授予的序号，任务源不提供时为零。
	ID        ExecutionID
	Route     protocol.Route
	DedupKey  string
	Deadline  time.Time
	ExpiresAt time.Time
	Token     []byte `json:"-"`
}

// Outcome 表达业务处理结果。机器中断和失权走归还或恢复路径。
type Outcome string

const (
	Succeeded Outcome = "succeeded"
	Retryable Outcome = "retryable"
	Failed    Outcome = "failed"
	Canceled  Outcome = "canceled"
)

// FailureCause 标识 SDK 判定的异常终结，和业务 ReasonCode 分开。
// 空值沿用处理器的业务结果。非空只允许终结为 Failed，不再调度下一次重试。
type FailureCause string

const (
	InvalidInput     FailureCause = "invalid_input"     // 原始输入永久无效或契约内解码失败。
	InvalidOutput    FailureCause = "invalid_output"    // 处理结果无法按声明编码。
	DeadlineExceeded FailureCause = "deadline_exceeded" // 截止时间已到，或下一次可执行时间已不早于截止时间。
)

// Completion 由任务源在核实执行权后原子提交，业务事务由适配器自行组织。
// 即使领取授权已换版或到期，仍按执行身份、凭据和有效期独立裁决。
// 查证优先按原尝试读已提交决定，不得用下一次执行的状态覆盖。
// 只允许对已领取的原尝试提交。永久解码错误由骨架提交 InvalidInput，临时装载故障走归还。
// 同一执行只能有一个提交内容。响应未知时只查证或按原身份、原内容幂等重提，禁止重跑处理器。
type Completion struct {
	Execution  Execution
	Cause      FailureCause
	Outcome    Outcome
	Output     []byte
	ReasonCode string
}

// Renewal 以执行身份和续期号唯一标识一次续期。骨架为同一执行串行续期，
// 结果未知时沿用原请求和旧凭据，不得换号再延长一次。
type Renewal struct {
	Execution Execution
	RequestID string
}

// Renewer 须先核实原请求身份并查续期决定，再验证新操作的当前凭据。
// 允许轮换凭据，同号重放返回原决定和仍有效的执行凭据，失权后不得复活。
// 结果未知时暂停可能产生副作用的操作，不能据此延长本地有效期。
type Renewer interface {
	Renew(context.Context, Renewal) (Execution, Decision, error)
}

// Releaser 在中断或未能开始处理时按原执行身份条件归还，响应未知时可幂等重试。
type Releaser interface {
	Release(context.Context, Execution) (Decision, error)
}

// Resolver 在提交结果未知时按执行身份查证。支持安全重提的来源可省略。
type Resolver interface {
	ResolveCommit(context.Context, ExecutionID) (Decision, error)
}

// Revocations 供主动撤销消费权的任务源提供。订阅异常关闭时停领，
// 按执行身份复核，再恢复监听。未确认持有前禁止继续产生业务副作用。
type Revocations interface {
	Watch(context.Context, protocol.Session) (<-chan Revocation, error)
	CheckOwnership(context.Context, Execution) (Ownership, error)
}

// Ownership 是当前执行权，与单次写入的 Decision 分开。零值或复核失败视为未知。
type Ownership string

const (
	Held             Ownership = "held"
	CancelRequested  Ownership = "cancel_requested" // 仍持有执行权，可条件提交取消。
	Revoked          Ownership = "revoked"          // 取消本地执行，禁止原执行提交、续期或归还。
	OwnershipUnknown Ownership = "unknown"
)

// Revocation 只作用于指定的执行尝试，不能取消后续重试。
type Revocation struct {
	Execution ExecutionID
	Reason    Ownership // 仅 CancelRequested 或 Revoked。
}

// ProgressReporter 按当前执行身份更新进度，进度不能替代最终提交。
type ProgressReporter interface {
	ReportProgress(context.Context, Execution, Progress) error
}

// Progress 的 Total 为零表示总量未知。
type Progress struct {
	Stage     string // 可选的公开阶段标识，最长 64 字节。
	Completed int64
	Total     int64
	Unit      string
}
