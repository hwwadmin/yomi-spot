package pgqueue

import (
	"context"
	"database/sql"

	"github.com/hwwadmin/yomi-spot/task"
)

// OpenProducerFunc 一次绑定共享声明、路由和类型化客户端。不同任务可复用同一配置。
//
// Deprecated: 新接入直接调用 OpenProducer。
type OpenProducerFunc[I, O any] func(context.Context, ProducerConfig, task.Definition[I, O]) (Producer[I, O], error)

// Producer 直接提供 Submit、Query、Wait、Cancel 和使用同一类型声明的 SubmitTx。
// SubmitTx 只借用同库事务，在该事务内核实实际范围，禁止另开事务。
// 宿主负责提交和回滚。引用在提交成功后生效，不能在原事务内等待执行。
type Producer[I, O any] interface {
	task.TypedClient[I, O]
	SubmitTx(context.Context, *sql.Tx, task.Request[I]) (task.Reference, error)
}

// OpenSchedulerFunc 提供采样、授权复核、占用、恢复、维护和未终结版本核对。
// 各项能力须绑定同一实际范围，启用 UsesRetryPlan，零 Worker 时仍回收失租并终结过期任务。
//
// Deprecated: 新接入直接调用 OpenScheduler。
type OpenSchedulerFunc func(context.Context, Binding) (task.Scheduler, error)

// OpenWorkerFunc 仅借用执行端权限。两种 PostgreSQL 入口均支持主动撤销和进度报告。
//
// Deprecated: 新接入直接调用 OpenWorker。
type OpenWorkerFunc func(context.Context, Binding) (Source, error)

// Source 是 PostgreSQL 队列交给 Worker 的执行端，不提供整池授权写入或独立预取。
type Source interface {
	task.CapableSource
	task.Renewer
	task.Releaser
	task.Resolver
	task.Revocations
	task.ProgressReporter
}
