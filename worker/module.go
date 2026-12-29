package worker

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Module 的进程级钩子均可省略，只管理本次运行的业务资源。
// Prepare 可初始化处理器闭包使用的依赖，无权替换控制通道、任务源或其他处理器。
// Check 在首次就绪和运行期间每次有效的 Run 心跳响应后执行。准备部分完成后失败仍须清理本次已取得的资源。
type Module struct {
	Prepare func(context.Context) error
	Check   func(context.Context) (Health, error)
	Collect func(context.Context) ([]protocol.Metric, error)
	Cleanup func(context.Context) error
}

// Health 的原因码须可公开，依赖异常细节由宿主处理。
type Health struct {
	Ready      bool
	ReasonCode string
}
