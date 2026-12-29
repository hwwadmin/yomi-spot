package provider

import (
	"context"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Provider 接受宿主已装配的云端依赖。Validate 只做本地检查。
// 调用异常时若不能证明请求未受理，写操作必须按结果未知处理。
type Provider interface {
	Validate(Profile) error
	Create(context.Context, CreateRequest) (Result, error)
	Observe(context.Context, []protocol.InstanceID) (Inventory, error)
	Discover(context.Context, Filter) (Inventory, error)
	Terminate(context.Context, TerminateRequest) (Result, error)
}

// LaunchValidator 可选，在启用资源池前本地校验平台对池标识、部署标识的要求。
type LaunchValidator interface {
	ValidateLaunch(protocol.Pool, string) error
}

// Preflight 是可选的远端预检。只读试算不触发此操作。
type Preflight interface {
	Check(context.Context, CreateRequest) (Result, error)
}

// Scope 是资源归属核验必须匹配的平台范围。
type Scope struct {
	Provider string
	Account  string
	Region   string
}

// Profile 描述同一管理范围内的候选规格，具体网络、镜像等由适配器绑定。
type Profile struct {
	Scope      Scope
	Candidates []Candidate
}

// Candidate 以 Key 关联平台模板，Priority 越小越优先。
type Candidate struct {
	Key         string
	Zone        string
	MachineType string
	OS          string
	Arch        string
	Slots       int
	Priority    int
	Bid         Bid
}

// Bid 必须明确选择平台默认规则或每小时最高价。金额使用十进制文本。
type Bid struct {
	Mode     BidMode
	MaxPrice string
	Currency string
}

// BidMode 未指定时不允许下单，适配器不支持限价时须拒绝该配置。
type BidMode string

const (
	PlatformDefault BidMode = "platform_default"
	PriceCeiling    BidMode = "price_ceiling"
)

// Owner 标识一次受管竞价节点分配，独立于可被重复使用的机器名称。
type Owner struct {
	Pool              protocol.Pool
	NodeID            string
	CreateOperationID string
}

// CreateRequest 只创建一台。重试必须使用同一绑定版本及幂等标识。
// 原模板已退役或创建响应不确定时先按归属查证，不得用新参数重放。
type CreateRequest struct {
	Owner          Owner
	Scope          Scope
	Candidate      Candidate
	IdempotencyKey string
	DeploymentID   string
}

// TerminateRequest 须以已核验归属和完整实例身份共同定位原目标。
type TerminateRequest struct {
	Owner       Owner
	Instance    protocol.InstanceID
	OperationID string
}
