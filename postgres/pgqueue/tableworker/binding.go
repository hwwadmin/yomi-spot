// Package tableworker 只负责已有 PostgreSQL 业务表的 Worker 装配。
// 处理器、输入和写回在类型擦除前一次绑定。调度端和标准队列无需导入本包。
package tableworker

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// BindFunc 只接受同一对 I、O。SDK 从 Mapping.Definition 取一次类型和编解码器，
// 同时生成任务源和骨架所需的绑定。Load、Finish、handler 任一为空均拒绝。
//
// Deprecated: 新接入直接调用 Bind。
type BindFunc[I, O any] func(pgqueue.Mapping[I, O], worker.Handler[I, O]) (Binding, error)

// Binding 的映射和处理器不可被调用方分别替换，仅提供可选的执行限制与错误分类。
type Binding struct {
	mapping      pgqueue.Mapping[[]byte, []byte]
	handle       worker.Handler[[]byte, []byte]
	Timeout      time.Duration
	Classify     func(error) worker.Failure
	NeedsWorkDir bool
}

// OpenFunc 验证连接、队列、共享列表和本机支持的类型子集，拒绝空绑定、重复或未声明类型。
// 返回值直接交给 worker.Bindings.Tasks，禁止再提供独立的 Handlers。
//
// Deprecated: 新接入直接调用 Open。
type OpenFunc func(context.Context, pgqueue.Binding, pgqueue.Table, Binding, ...Binding) (Source, error)

// Source 不提供后台预取，进度与撤销通过 SDK 执行记录管理。
type Source interface {
	worker.BoundSource
	task.CapableSource
	task.Renewer
	task.Releaser
	task.Resolver
	task.Revocations
	task.ProgressReporter
}
