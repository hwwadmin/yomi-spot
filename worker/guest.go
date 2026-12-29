package worker

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Guest 是竞价节点的本机身份能力，不包含云资源管理和凭据发现。
type Guest interface {
	Identity(context.Context) (protocol.InstanceID, error)
}

// InterruptionObserver 是支持抢占预告的 Guest 可选能力。
// 无预告返回 nil，观测失败需返回错误，不能据此推断机器已被回收。
type InterruptionObserver interface {
	Interruption(context.Context) (*protocol.Interruption, error)
}
