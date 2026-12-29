package worker

import (
	"context"
	"log/slog"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Handler 可直接使用接收上下文和业务输入的普通函数。处理器应响应取消，
// 无需处理序列化、续期、提交或决定下一次执行位置。
type Handler[I, O any] func(context.Context, I) (O, error)

// BindFunc 声明 SDK 将共享任务声明和处理器转换为统一运行时绑定的签名。
// 不同输入输出类型可共存于同一个 Worker。永久解码失败不调用处理器，按原尝试提交 InvalidInput。
// 结果无法编码时同样提交 InvalidOutput，不得伪装为成功、重跑处理器或无限归还。
//
// Deprecated: 新接入直接调用 Bind。
type BindFunc[I, O any] func(task.Definition[I, O], Handler[I, O]) Binding

// Binding 是骨架使用的字节级绑定。已有原始字节处理器也可直接绑定。
// Type 由声明提供，注册时从全部绑定汇总能力。Classify 为空时按有限重试处理。
type Binding struct {
	Type         protocol.TaskType
	Handle       Handler[[]byte, []byte]
	Timeout      time.Duration
	Classify     func(error) Failure
	NeedsWorkDir bool
}

// BoundSource 一次交付执行端与已匹配的处理器。骨架读取不可变绑定的副本，
// 直接用于能力登记和任务执行。原生队列与标准队列无须实现。
type BoundSource interface {
	task.TaskSource
	Handlers() []Binding
}

// ExecutionContext 是传入处理器的上下文可选视图。仅需执行信息的业务才依赖该契约。
type ExecutionContext interface {
	context.Context
	Execution() Execution
}

type executionKey struct{}

// ExecutionFrom 从 Handler 的上下文或标准派生上下文中获取本次执行信息。
func ExecutionFrom(ctx context.Context) (Execution, bool) {
	x, ok := ctx.Value(executionKey{}).(Execution)
	return x, ok
}

// TryReport 尽力报告进度。暂不可用或未启用时返回 false，取消以 ctx.Err() 为准。
func (x Execution) TryReport(ctx context.Context, p task.Progress) bool {
	return x.Report != nil && ctx.Err() == nil && x.Report(ctx, p) == nil
}

// Execution 不含领取凭据、实例身份或调度策略。WorkDir 和 Report 按能力提供。
type Execution struct {
	WorkerID  protocol.WorkerID
	Attempt   int // 按实际领取次数计数，非业务失败次数。
	TaskID    string
	DedupKey  string
	AttemptID string
	Logger    *slog.Logger
	WorkDir   string
	Report    func(context.Context, task.Progress) error
}

// Failure 只允许向任务源提交可公开的分类码。
type Failure struct {
	Code      string
	Retryable bool
}
