package txqueue

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Claim 以 Authority.Session 和 RequestID 唯一，重放时比对原授权和有序路由。
// 先查原决定，再判断能否新增。仅记录确定的 Applied 或 NotApplied。
// 查无记录且迟到请求仍可能生效时返回 Unknown，禁止据此补领或释放占位。
// Applied 结合原会话、TaskID 和 AttemptID 找回原执行，不从任务当前尝试反推。历史身份失效后不能重新执行。
type Claim struct {
	Authority task.Authority
	RequestID string
	Routes    []protocol.Route
	Decision  task.Decision
	TaskID    string
	AttemptID string
	Reason    task.DispatchReason
	RetryAt   time.Time
}

// TaskRecord 跨尝试按队列和 TaskID 唯一。首次实际授予执行权时从当前已安装授权
// 复制退避安排及版本，后续查原记录，严禁按本机配置或最新授权重建。
// 仅已确认的业务失败推进 FailureCount。失租、坏行、重放和存储冲突均不消耗间隔。
// 未领取的终结允许没有重试安排和尝试。Terminal 非空则不再加入需求和领取。
type TaskRecord struct {
	Round        uint64
	Reference    task.Reference
	PlanVersion  protocol.AllocationID
	RetryDelays  []time.Duration
	RetryByCode  map[string][]time.Duration
	FailureCount int
	RetryAt      time.Time
	Terminal     *Terminal
}

// Terminal 与领域写入、辅助表终态和原请求决定原子提交。无执行权时以任务及原行版本
// 条件写入，核实无有效持有者，重复维护查原决定。Superseded 仅作废原行，不写任务终态。
// 先挡住已到期或来不及开始的任务。按退避推算的下次时间不早于截止时直接终结。
type Terminal struct {
	RowVersion string
	AttemptID  string
	Outcome    task.Outcome
	Cause      task.FailureCause
	ReasonCode string
}

// Attempt 按原执行身份查证。执行权与领取许可独立，换版不撤销已有执行。
// 原行身份、版本和路由在领取时固定。
// LastRenewalID 与新凭据同时更新，同号重放不再延长。执行凭据仅用于执行权核对。
// End 为空时须复核执行权。没有阻止迟到写入的证据时，查证只能返回 Unknown。
type Attempt struct {
	CancelRequested    bool `json:"-"` // 仅 ActiveFor 联查得到，不随尝试持久化。
	Round              uint64
	StartedAt, EndedAt time.Time
	Execution          task.Execution
	RowVersion         string
	Priority           int
	ReadyAt            time.Time
	LastRenewalID      string
	End                *AttemptEnd
}

// EndReason 唯一确定可重放的操作。只有原操作可返回 Applied，其他操作返回 Lost。
type EndReason string

const (
	Submitted EndReason = "submitted"
	Released  EndReason = "released"
	Lost      EndReason = "lost" // 失权或原业务行已失效，不能重放为提交成功。
)

// AttemptEnd 在执行结束时唯一写入，先查原决定，再验证当前执行权。
// 同号异内容拒绝覆盖。仅提交请求记录 ContentID。旧版本失效不写入新版本结果。
// 领域更新、失败计数、退避或终态与释放占用同事务提交。失权不消耗预算。
type AttemptEnd struct {
	ReasonCode   string
	Reason       EndReason
	ContentID    string
	Outcome      task.Outcome
	Cause        task.FailureCause
	FailureCount int
	RetryAt      time.Time
}
