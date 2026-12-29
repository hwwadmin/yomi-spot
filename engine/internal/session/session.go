package session

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Current 保留当前会话的最新观测、待确认指令与仍可能生效的旧许可。
// 降额未确认且旧许可未过期时，不能把释放中的额度再分配给其他会话。
type Current struct {
	Claims protocol.ClaimCapabilities
	Mode   protocol.ClaimMode
	// 任务源已确认的本会话条目版本，与整池快照的最新修订号分开。
	InstalledGrant *protocol.AllocationID
	// 最近一次授权事务的进展复核，普通心跳不能刷新该时间。
	LastReviewAt  time.Time
	ReviewVersion string
	ID            protocol.Session
	Latest        *protocol.Heartbeat
	ReceivedAt    time.Time
	Issued        protocol.Command
	Unexpired     []protocol.Command
}

// Admission 是核对心跳、身份、本地自检和许可后的容量事实。
// 常驻和竞价使用相同的判定结果。撤销接单与确认排空是两个独立条件。
type Admission struct {
	Session       protocol.Session
	Effective     protocol.Capacity
	ReservedQuota int
	ClaimsStopped bool
	Drained       bool
	CanResume     bool
	ReasonCode    string
}
