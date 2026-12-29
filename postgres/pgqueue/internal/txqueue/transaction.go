package txqueue

import (
	"context"
	"database/sql"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// TransactFunc 绑定角色连接和时限，核实实际队列，保护整个读集和唯一键。
// 授权复核使用 task.AdmissionPlan，领取使用 task.DispatchPlan，写入前复核版本和时效。
// 每次仅借出一个事务，出错整笔回滚。只有确定回滚的冲突才允许从原请求查证开始重试。
type TransactFunc func(context.Context, protocol.QueueRef, func(context.Context, *sql.Tx) error) (Status, error)

// Status 只表示事务结果。提交预留或拒领决定也属于 Committed。
// Uncertain 和未知值保留原请求与占位。回滚本次事务不能证明更早的操作未生效。
type Status string

const (
	Committed  Status = "committed"
	RolledBack Status = "rolled_back"
	Conflict   Status = "conflict"
	Uncertain  Status = "uncertain"
)
