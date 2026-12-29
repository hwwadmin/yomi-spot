package protocol

// ClaimMode 由池指定要求，按实际任务源能力准入，禁止隐式降级。
type ClaimMode string

const (
	// SingleSource 只适用于池内只有一种 Worker 来源的场景。
	SingleSource ClaimMode = "single_source"
	// AtomicReservation 在领取事务内强制常驻预留与整池竞价额度。
	AtomicReservation ClaimMode = "atomic_reservation"
	// BoundedPrefetch 显式接受控制指令生效前的短时竞争。
	BoundedPrefetch ClaimMode = "bounded_prefetch"
)

// QueueScope 是同一分配范围的非敏感逻辑标识，不含连接串或凭据，不能用于鉴权。
type QueueScope string

// QueueRef 以实际分配范围和资源池共同定位队列。相同池名不能替代范围核验。
type QueueRef struct {
	Scope QueueScope
	Pool  Pool
}

// ClaimCapabilities 来自实际领取适配器。未声明时仅允许单来源、无后台预取的拉取。
// 有独立接收缓冲的来源必须能按许可停领并交回剩余任务。
type ClaimCapabilities struct {
	Scope    QueueScope
	Modes    []ClaimMode
	Buffered bool
}

// AllocationID 在一个 QueueRef 内按控制权代次、整池修订号排序。
// 整池快照使用最新版本，单个会话使用其授权最后一次发生变化的版本。
type AllocationID struct {
	Epoch    uint64
	Revision uint64
}
