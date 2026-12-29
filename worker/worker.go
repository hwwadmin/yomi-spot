package worker

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Worker 一次 Run 借用一组依赖。取消上下文触发停领、收尾、清理和离线。
// Run 返回是本次依赖不再被使用的边界，包含初始化失败和取消路径。
// 更换任务源、客户端或业务钩子须等待旧 Run 返回，再以新启动身份注册、自检和获准。
// Update 仅替换运行限额，失败时保留原值，不授予新的领取权限。
type Worker interface {
	Run(context.Context, Bindings) error
	// Shutdown 从宿主发起，不在 Handler 或生命周期回调内调用。停止新领取，
	// 维持续租和心跳直至在途处理、提交及清理结束。超时触发强制取消并返回
	// ctx.Err()，此时仍须等 Run 返回才能关闭依赖。未运行时无操作。
	Shutdown(context.Context) error
	Update(Tuning) error
}

// Control 是宿主提供的已认证通信通道。两端使用同一套消息，不限定传输协议。
type Control interface {
	Register(context.Context, protocol.Registration) (protocol.Registered, error)
	Heartbeat(context.Context, protocol.Heartbeat) (protocol.Command, error)
	Leave(context.Context, protocol.Departure) error
}
