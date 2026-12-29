// Package smoke 只供单台联调。这里的镜像、签名、通信与参数来源由测试宿主提供。
package smoke

import (
	"crypto/ed25519"
	"errors"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	Pool       = protocol.Pool{Namespace: "yomi-smoke", Name: "one"}
	Def        = task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
	Route      = protocol.Route{Type: Def.Type, Queue: "smoke"}
	Ref        = protocol.QueueRef{Pool: Pool, Scope: "smoke"}
	errRelease = errors.New("invalid smoke release")
)

func Executable() string { return deploy.Executable() }

func Install(source, dest, id string, key ed25519.PublicKey) error {
	return deploy.Install(source, dest, deploy.InstallConfig{DeploymentID: id, PublicKey: key, Versions: protocol.Versions{Min: 1, Max: 1}, Routes: []protocol.Route{Route}})
}
