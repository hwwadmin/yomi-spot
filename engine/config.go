package engine

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Config 仅作用于当前副本。ControllerID 必填，协议版本缺省采用 SDK 支持的范围。
type Config struct {
	ControllerID     string
	Versions         protocol.Versions
	Timing           Timing
	MaintenanceBatch int
}

// 默认控制时序允许多个心跳周期内完成续期。各池的容量上下限仍由宿主决定。
const (
	DefaultReconcileInterval = 5 * time.Second
	DefaultHeartbeatTimeout  = 20 * time.Second
	DefaultPermitDuration    = 15 * time.Second
	DefaultLeaseDuration     = 30 * time.Second
	DefaultRenewInterval     = 10 * time.Second
)

// Timing 中零值采用 SDK 默认值。租约需在失效前续期，心跳周期须短于
// 心跳超时和许可期限。失效或不兼容的配置在授权前拒绝。
type Timing struct {
	ReconcileInterval   time.Duration
	MaintenanceInterval time.Duration
	LeaseDuration       time.Duration
	RenewInterval       time.Duration
	HeartbeatTimeout    time.Duration
	// OfflineGrace 从首次确认失联起算，缺省取心跳超时与许可周期中的较大值。
	OfflineGrace     time.Duration
	PermitDuration   time.Duration
	CommandTimeout   time.Duration // 指令未确认时暂停常驻或排空竞价，缺省取心跳超时。
	OperationTimeout time.Duration
	ShutdownTimeout  time.Duration
}

// ScalingPolicy 仅在启用竞价时需要。MaxSpotNodes 必须为正，计入所有未确认释放的占位。
// 零保底与零保温有效。BacklogPerSlot 缺省为 1，限制采购不限制已有工作收尾。
type ScalingPolicy struct {
	MinSlots       int
	MinSpotNodes   int
	MaxSpotNodes   int
	BacklogPerSlot int
	MaxQueueWait   time.Duration
	Windows        ScalingWindows
	Limits         ScalingLimits
}

// ScalingWindows 调整降载确认与机器复用，零值使用默认窗口。
type ScalingWindows struct {
	ScaleOutWindow   time.Duration
	ScaleInWindow    time.Duration
	ScaleOutCooldown time.Duration
	ScaleInCooldown  time.Duration
	RequiredSamples  int
	MinUptime        time.Duration
	IdleTimeout      time.Duration
	DrainTimeout     time.Duration // 排空超时只告警，不强制中止执行。零值 10 分钟。
}

// ScalingLimits 是步长和寿命限制。零寿命表示无主动到期策略。
type ScalingLimits struct {
	MaxCreatePerStep    int
	MaxDrainPerStep     int
	MaxPurchasesPerHour int
	MaxLifetime         time.Duration
	ReplacementLead     time.Duration
}

// ConfigError 只暴露字段路径及可公开的原因码，不能回显配置值。
type ConfigError interface {
	error
	Field() string
	Code() string
}
