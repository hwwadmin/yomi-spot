package cvm

import "time"

// Config 的模板以 provider.Candidate.Key 关联。认证材料与已认证客户端必须二选一。
// 账号、地域由绑定的 provider.Profile.Scope 统一指定，客户端必须与其一致。
// 宿主等待旧池绑定退役后再释放客户端，不得回退到默认凭据链。
type Config struct {
	Templates   map[string]Template
	Credentials *Credentials `json:"-"`
	Client      Client       `json:"-"`
	Requests    RequestPolicy
}

// RequestPolicy 的零值采用 SDK 默认时限和限流策略。
// 未确认创建结果前不得通过重试变更令牌、模板或部署标识。
type RequestPolicy struct {
	RequestTimeout time.Duration
	Limits         map[string]RateLimit
	MaxAttempts    int
	MaxBackoff     time.Duration
}

// Credentials 仅供当前适配器在内存中使用。临时凭据需同时提供令牌和到期时间。
type Credentials struct {
	SecretID  string `json:"-"`
	SecretKey string `json:"-"`
	Token     string `json:"-"`
	ExpiresAt time.Time
}

// Template 指定单台竞价节点的基础资源，不包含业务启动脚本或登录凭据。
type Template struct {
	VPCID            string
	SubnetID         string
	ImageID          string
	SecurityGroupIDs []string
	SystemDiskType   string
	SystemDiskGiB    int
	InstanceRole     string
}

// RateLimit 以同一账号、地域和 API 为共享限流范围。
type RateLimit struct {
	RequestsPerSecond int
	Burst             int
}
