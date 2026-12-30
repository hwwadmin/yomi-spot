package state

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Store 协调单池单写及运行事实的原子变更。参数、许可配置和云请求不入库。
// Commit 须将 CommitID 与修订号原子写入快照。回执不明时引擎先续租再读取，
// 同一池的续租须与提交串行化，续租成功后的 Read 必须能看到此前提交。
type Store interface {
	Leadership
	Reader
	Commit(context.Context, Change) (uint64, error)
}

// Leadership 以存储端时间为准，易主时递增 Epoch。
// 续约和释放必须核对当前持有者及代次，失效的租约不可续活。
type Leadership interface {
	Acquire(ctx context.Context, pool protocol.Pool, holder string, ttl time.Duration) (Lease, error)
	Renew(context.Context, Lease, time.Duration) (Lease, error)
	Release(context.Context, Lease) error
}

// Lease 仅用于控制端写入隔离，与任务执行权互相独立。
type Lease struct {
	Pool      protocol.Pool
	Holder    string
	Epoch     uint64
	ExpiresAt time.Time
}

// Reader 获取同一修订号下的完整运行快照，试算只使用读取能力。
type Reader interface {
	Read(context.Context, protocol.Pool) (Snapshot, error)
}

// SessionArchive 是支持历史归档的存储扩展。首次查询 before 为零，后续传入 Next。
// 归档会话不能用于恢复接单，但跨队列切换时仍要核查它们持有的执行。
type SessionArchive interface {
	ArchivedSessions(ctx context.Context, pool protocol.Pool, before int64, limit int) (SessionPage, error)
	ResidentBootUsed(context.Context, protocol.WorkerID, string) (bool, error)
}

type SessionPage struct {
	Rows []ArchivedSession
	Next int64 // 零表示无下一页。
}

type ArchivedSession struct {
	Session    Session
	ArchivedAt time.Time
}

// Pause 仅记录管理员已请求的池级停领和暂停伸缩状态。
type Pause struct {
	Scaling bool
	Claims  bool
}

// Snapshot 包含恢复调度所需的事实，不能据此重建宿主配置。
type Snapshot struct {
	// 仅由实现 SessionArchive 并持久保护历史 BootID 的存储在 Read 时开启。
	// 其它存储继续由快照保留全部常驻代次。
	LatestResidentOnly  bool            `json:"-"`
	ResidentMaintenance map[string]bool // 按池内常驻身份保存，仅记录维护中的成员。
	Pause               Pause
	QueueScope          protocol.QueueScope // 最近一次核实并启用的实际队列归属。
	QueueOperationID    string              // 最近一次绑定或切换对应的非敏感操作标识，供响应丢失后核对。
	Pool                protocol.Pool
	Revision            uint64
	LastCommitID        string // 最近一次变更的标识，用于区分本次提交和其他写入。
	Scaling             ScalingHistory
	Nodes               []Node
	Sessions            []Session
	Operations          []Operation
	Notifications       []Notification
	Purchases           []Purchase
	LastReasonCode      string
}

// Change 提交时须在同一事务核对租约、池归属与预期版本。
// 按各自身份更新所列记录，未列的保持不变。采购和事件按唯一标识追加。
// 创建占位与操作登记、节点终结与恢复通知分别同批提交。
type Change struct {
	CommitID            string          // 引擎生成。自定义存储调用 Snapshot.Apply 时自动保存。
	ResidentMaintenance map[string]bool // 增量。true 停领，false 解除，未列出则保持。
	// PruneEndedBefore 非零时按同一修订号清理已结束节点和不再需要的关联记录。
	PruneEndedBefore time.Time
	Pause            *Pause
	QueueChange      *QueueChange // nil 保持原范围，首次绑定或受控切换时显式提供。
	Lease            Lease
	ExpectedRevision uint64
	Scaling          *ScalingHistory
	Nodes            []Node
	Sessions         []Session
	Operations       []Operation
	Notifications    []Notification
	Purchases        []Purchase
	Events           []Event
	ReasonCode       string
}

// QueueChange 只记录已核实的运行归属变化。与租约、修订号和旧范围同事务核对。
// From 仅首次登记可以为空。保留操作标识用于接管查证，不保存配置、迁移凭据或连接参数。
type QueueChange struct {
	From        protocol.QueueScope
	To          protocol.QueueScope
	OperationID string
}
