package reconcile

import (
	"context"

	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

// Reconciler 复核已登记操作。接管控制权后，缺少原请求的创建操作只能查证。
type Reconciler interface {
	Reconcile(context.Context, Pending) (state.Change, error)
}

// Pending 引用提交时使用的控制权和修订号。Original 仅在原进程内可用，
// 旧适配器退役后或重启后只能对账，不能从同名候选或状态记录重建请求。
type Pending struct {
	Lease     state.Lease
	Revision  uint64
	Node      state.Node
	Operation state.Operation
	Original  *provider.CreateRequest
}
