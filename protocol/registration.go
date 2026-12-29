package protocol

import (
	"errors"
	"time"
)

// ErrRegisterRequired 仅在新控制端确认上一次会话仍是最新一代时返回。
var ErrRegisterRequired = errors.New("worker registration required")

// ErrUnavailable 表示短暂不可用，注册可沿用同一启动标识重试。
var ErrUnavailable = errors.New("control temporarily unavailable")

// Versions 是双方支持的协议版本闭区间。
type Versions struct {
	Min uint32
	Max uint32
}

// Build 描述实际运行的程序。制品摘要用于版本核对，不包含配置摘要。
type Build struct {
	DeploymentID string
	Version      string
	SHA256       string
	OS           string
	Arch         string
}

// Offer 声明从已核验的处理器绑定推导的版本和本机上限。具体队列和分区由池路由决定。
type Offer struct {
	Types       []TaskType
	Slots       int
	TypeLimits  []TypeLimit
	MaxPrefetch int
}

// Registration 仅陈述进程观测到的事实，控制端还需核对宿主认证结果。
// 同一次 Run 的注册重试沿用 BootID。替换绑定重新运行时必须生成新 BootID。
type Registration struct {
	Pool              Pool
	Source            Source
	ResidentID        string // 仅常驻提供，竞价节点由控制端按已核实的实例反查。
	BootID            string
	Previous          *Session // 接管后换代时核对旧会话，防止迟到请求替换新进程。
	Instance          *InstanceID
	Build             Build
	Versions          Versions
	Features          []string
	Offer             Offer
	HeartbeatInterval time.Duration
	Claims            ClaimCapabilities
}

// Registered 确定会话归属和协商模式。确认的 Session.Scope 必须与实际领取端一致。
// 注册成功不授予领取权限。简易单来源拉取也必须在领取时检查会话范围。
type Registered struct {
	Session  Session
	Version  uint32
	Features []string
	Mode     ClaimMode // 本次会话协商结果，必须符合池要求与任务源能力。
	Command  Command
}
