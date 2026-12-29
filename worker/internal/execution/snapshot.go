package execution

import (
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Snapshot 为同一时点的领取入口、槽位及待查证工作。
// 本地待查证会阻止排空，即使队列已终结。不得用本地占用补齐采样。
// 未知领取按范围、会话和原请求查证，待查证记录不保留分配函数或新增领取权限。
type Snapshot struct {
	ResourceBlocked bool
	ClaimsStopped   bool
	Occupied        protocol.Occupancy
	Usage           []protocol.RouteUsage
	PendingClaims   []task.ClaimKey
	Active          []task.ExecutionID
	// 待查证提交和归还仍属于 Active，不能重复计入 Occupied。
	PendingCommits  []task.ExecutionID
	PendingReleases []task.ExecutionID
	// 未确认续期仍归原执行，复用原请求号，不额外计槽。令牌仅由执行侧持有。
	PendingRenewals map[task.ExecutionID]string
}
