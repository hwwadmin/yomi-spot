package lifecycle

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/worker/internal/execution"
)

// Executor 是生命周期控制所需的执行侧能力。停领须关闭预取，保留在途任务的续期与提交。
// Cancel 只在失权、中断或退出等必须终止执行的场景使用。
// WaitIdle 需等待待查证领取、执行、提交、归还及所有依赖调用结束。
// 等待超时不表示已排空，也不授权关闭仍在使用的依赖。
type Executor interface {
	WaitIdle(context.Context) error
	Apply(context.Context, protocol.Command) error
	StopClaims(context.Context) error
	Snapshot() execution.Snapshot
	Cancel(context.Context) error
}
