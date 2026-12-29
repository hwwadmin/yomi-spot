package engine

import (
	"context"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// Engine 嵌入宿主常驻服务。Run 借用状态存储至返回，取消上下文只停止本副本。
// 首次 ApplyPool 可与 Run 并发进入，等待状态存储可用或上下文取消。
// Run 初始化失败或退出时唤醒等待者并返回错误。宿主无须轮询或休眠猜测就绪。
// ApplyPool 只允许首次登记或同一实际范围内替换。激活前必须核对持久归属、路由和
// 各角色实际范围，校验失败保留旧值。跨范围切换只能使用 SwitchQueue。
// RemovePool 成功时该池已停止引用依赖，不能借删除再登记绕过存量任务核验。
type Engine interface {
	Run(context.Context, Config, Dependencies) error
	ApplyPool(context.Context, PoolConfig, PoolDependencies) (Retirement, error)
	SwitchQueue(context.Context, PoolConfig, PoolDependencies, QueueSwitch) (Retirement, error)
	RemovePool(context.Context, protocol.Pool) error
	Control
	Management
}

// Retirement 的 Done 关闭后旧池依赖已无在途调用，宿主才能释放仅归旧版本使用的资源。
// 首次登记返回已关闭的通道，更新失败不发生退役。等待超时不代表依赖已经释放。
// Done 不证明旧队列已排空或移交。
type Retirement struct {
	Done <-chan struct{}
}

// Dependencies 由宿主显式构造，存储更换需先等本次 Run 结束。
type Dependencies struct {
	Store state.Store
	// Events 可选，非阻塞投递。宿主应在 Run 返回后关闭通道。
	Events chan<- Event
}

// Control 由宿主已鉴权的通信入口调用。每次都须核对身份与消息所属范围，
// 不能仅凭消息中的会话号或云实例 ID 建立信任。
type Control interface {
	Register(context.Context, Identity, protocol.Registration) (protocol.Registered, error)
	Heartbeat(context.Context, Identity, protocol.Heartbeat) (protocol.Command, error)
	Leave(context.Context, Identity, protocol.Departure) error
	ReportDeployment(context.Context, Identity, deploy.Report) error
}

// Identity 由宿主独立核验。常驻绑定 Principal，竞价另核对完整实例身份。
type Identity = protocol.Identity
