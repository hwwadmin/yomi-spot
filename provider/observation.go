package provider

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Filter 对整个池盘点，指定创建操作后仅查找该操作的匹配资源。
type Filter struct {
	Scope             Scope
	Pool              protocol.Pool
	CreateOperationID string
}

// Inventory 只有在请求范围完整、所有分页成功时才能置 Complete。
// 盘点未返回某实例不能单独证明该实例已释放。
type Inventory struct {
	Complete   bool
	ObservedAt time.Time
	Instances  []Observation
	RequestIDs []string
}

// Observation 的 Owner 为 nil 表示归属证据不足。
type Observation struct {
	Instance     protocol.InstanceID
	Owner        *Owner
	State        InstanceState
	CreatedAt    time.Time
	Interruption *protocol.Interruption
}

// InstanceState 区分明确释放与查询无结论。
type InstanceState string

const (
	InstanceUnknown InstanceState = "unknown"
	Provisioning    InstanceState = "provisioning"
	Running         InstanceState = "running"
	Stopped         InstanceState = "stopped"
	Terminating     InstanceState = "terminating"
	Released        InstanceState = "released"
)

// Result 的 Accepted 仅表示已受理。未拿到实例 ID 时按原创建操作对账。
type Result struct {
	Status     OperationStatus
	Instance   *protocol.InstanceID
	RequestID  string
	Failure    FailureKind
	RetryAfter time.Duration
}

// OperationStatus 将明确拒绝与结果未知分开。
type OperationStatus string

const (
	Accepted  OperationStatus = "accepted"
	Confirmed OperationStatus = "confirmed"
	Rejected  OperationStatus = "rejected"
	Uncertain OperationStatus = "uncertain"
)

// FailureKind 供引擎决定退避、阻断或换候选，不包含平台原始错误。
type FailureKind string

const (
	NoCapacity        FailureKind = "no_capacity"
	RateLimited       FailureKind = "rate_limited"
	QuotaExceeded     FailureKind = "quota_exceeded"
	AccessDenied      FailureKind = "access_denied"
	InvalidParameters FailureKind = "invalid_parameters"
	BillingDenied     FailureKind = "billing_denied"
	Temporary         FailureKind = "temporary"
)
