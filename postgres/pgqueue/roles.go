package pgqueue

import (
	"context"
	"database/sql"

	"github.com/hwwadmin/yomi-spot/task"
)

// Producer 直接提供 Submit、Query、Wait、Cancel 和使用同一类型声明的 SubmitTx。
// SubmitTx 只借用同库事务，在该事务内核实实际范围，禁止另开事务。
// 宿主负责提交和回滚。引用在提交成功后生效，不能在原事务内等待执行。
type Producer[I, O any] interface {
	task.TypedClient[I, O]
	SubmitTx(context.Context, *sql.Tx, task.Request[I]) (task.Reference, error)
}

// Source 是 PostgreSQL 队列交给 Worker 的执行端，不提供整池授权写入或独立预取。
type Source interface {
	task.CapableSource
	task.Renewer
	task.Releaser
	task.Resolver
	task.Revocations
	task.ProgressReporter
}
