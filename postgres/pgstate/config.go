package pgstate

import (
	"database/sql"
	"time"
)

// Config 只约束状态存储。仅保存租约、已发布授权版本、实际创建时的部署标识等运行事实。
// 不保存队列配置、分配明细或可重放的云请求。连接借用至引擎 Run 返回。
type Config struct {
	DB                 *sql.DB `json:"-"`
	Schema             string
	TransactionTimeout time.Duration
	LockTimeout        time.Duration
	EventRetention     time.Duration
}
