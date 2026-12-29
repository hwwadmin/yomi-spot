package engine

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// QueueSwitch 只用于同一池切换实际分配范围。旧提交入口须持续封闭，旧领取许可须失效。
// 引擎须核对目标 Routing、控制权、旧范围、预期池修订号、证据有效期与实际占用。
// 未知、过期或冲突时拒绝切换。非敏感操作 ID 用于幂等查证。
// 只能提交一种完成证据，冻结后核实的全零存量或覆盖全部存量的已确认移交。
type QueueSwitch struct {
	OperationID       string
	From              protocol.QueueRef
	To                protocol.QueueRef
	ExpectedRevision  uint64
	SubmissionsClosed bool
	ClaimsStopped     bool
	CheckedAt         time.Time
	ValidUntil        time.Time
	Drained           *QueueBacklog
	Handoff           *HandoffReceipt
}

// QueueBacklog 来自冻结后的完整核对，包括控制端未送达的恢复通知。
// 不能用普通需求样本、进程排空确认或 Retirement.Done 代替。
type QueueBacklog struct {
	Complete          bool
	Ready             int64
	Deferred          int64 // 包括延迟、退避及等待依赖。
	Active            int64
	Unresolved        int64 // 包括未知领取、提交和归还。
	PendingRecoveries int64
}

// HandoffReceipt 由宿主显式提交，证明原任务及未完成操作已移交并由目标接管。
// ReceiptID 是与切换操作和两端范围关联的非鉴权标识，不能让旧执行获得目标写入权。
type HandoffReceipt struct {
	ReceiptID   string
	AcceptedAt  time.Time
	Transferred QueueBacklog
}
