package pgqueue

import (
	"context"

	"github.com/hwwadmin/yomi-spot/task"
)

// 旧函数类型仅用于保持现有接入方的源码兼容。
// OpenProducerFunc 一次绑定共享声明、路由和类型化客户端。不同任务可复用同一配置。
//
// Deprecated: 新接入直接调用 OpenProducer。
type OpenProducerFunc[I, O any] func(context.Context, ProducerConfig, task.Definition[I, O]) (Producer[I, O], error)

// OpenSchedulerFunc 提供采样、授权复核、占用、恢复、维护和未终结版本核对。
// 各项能力须绑定同一实际范围，启用 UsesRetryPlan，零 Worker 时仍回收失租并终结过期任务。
//
// Deprecated: 新接入直接调用 OpenScheduler。
type OpenSchedulerFunc func(context.Context, Binding) (task.Scheduler, error)

// OpenWorkerFunc 仅借用执行端权限。两种 PostgreSQL 入口均支持主动撤销和进度报告。
//
// Deprecated: 新接入直接调用 OpenWorker。
type OpenWorkerFunc func(context.Context, Binding) (Source, error)

// BindFinalizerFunc 只提取映射的类型和 Finish，不要求控制进程装配 Load 或处理器。
//
// Deprecated: 新接入直接调用 BindFinalizer。
type BindFinalizerFunc[I, O any] func(Mapping[I, O]) (Finalizer, error)

// OpenTableSchedulerFunc 有截止时间时要求覆盖全部路由类型的 Finish，拒绝缺失、重复和空绑定。
// 提供授权、重试安排、采样、占用、恢复和维护。即使无 Worker 也可在同库事务内
// 终结过期工作。采样始终只读。仅在确实覆盖全部未终结类型时提供 Compatibility。
//
// Deprecated: 新接入直接调用 OpenTableScheduler。
type OpenTableSchedulerFunc func(context.Context, Binding, Table, ...Finalizer) (task.Scheduler, error)

// ActiveAttemptFunc 供需要展示处理中状态的项目只读查询。只返回有效尝试的非鉴权 ID。
// 无持有者不等于已完成，终态以业务表为准。查询失败不能视为空闲。
//
// Deprecated: 新接入直接调用 ActiveAttempt。
type ActiveAttemptFunc func(context.Context, Binding, task.Reference) (attemptID string, active bool, err error)
