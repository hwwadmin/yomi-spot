package protocol

// Pool 是调度、任务分配和资源归属的共同边界。
type Pool struct {
	Namespace string
	Name      string
}

// Source 决定机器的管理权限，两种来源共享进程控制协议。
type Source string

const (
	Resident Source = "resident"
	Spot     Source = "spot"
)

// WorkerID 在一次进程重启前后保持稳定。竞价 Worker 以受管节点 ID 标识。
type WorkerID struct {
	Pool   Pool
	Source Source
	ID     string
}

// Session 由控制端签发。Generation 按 Worker 单调递增，ID 不作为认证凭据。
type Session struct {
	Scope      QueueScope // 准入时核实的实际队列范围，随会话固定。
	Worker     WorkerID
	BootID     string
	ID         string
	Generation uint64
}

// InstanceID 联合定位云实例。常驻 Worker 无需提供此项。
type InstanceID struct {
	Provider string
	Account  string
	Region   string
	ID       string
}

// TaskType 标识一次处理所使用的输入、输出契约。
type TaskType struct {
	Name          string
	InputVersion  string
	OutputVersion string
}

// Route 是可独立匹配的任务组。资源特征或分区不同的工作使用不同的路由。
type Route struct {
	Type          TaskType
	Queue         string
	Partition     string
	ResourceClass string
}

// Capacity 描述所有兼容路由共享的总槽位。单个空槽不能同时分配给多个路由。
type Capacity struct {
	Slots      int
	Routes     []Route
	TypeLimits []TypeLimit
}

// TypeLimit 在全部队列和分区上共同限制同一任务类型。未列出的类型只受总量限制。
type TypeLimit struct {
	Type     TaskType
	MaxSlots int
}

// Identity 是宿主认证后的身份，禁止从未核实的 Worker 消息直接构造。
type Identity struct {
	Principal string
	Instance  *InstanceID
}
