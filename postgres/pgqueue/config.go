package pgqueue

import (
	"database/sql"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

// Binding 借用该角色的连接池。宿主管理连接和迁移，SDK 从实际数据库核实队列范围。
// 默认 schema 可省略。时长为零使用默认值，负值无效。SampleValidity 仅用于调度端，
// LeaseDuration 仅用于执行端。事务冲突由 SDK 有界重试，不占用业务重试预算。
type Binding struct {
	DB                 *sql.DB `json:"-"`
	Schema             string
	TransactionTimeout time.Duration
	SampleValidity     time.Duration
	LeaseDuration      time.Duration
}

// 执行租约和需求样本有效期均不延长引擎许可。
const (
	DefaultLeaseDuration  = 60 * time.Second
	DefaultSampleValidity = 15 * time.Second
)

// ProducerConfig 为标准队列提交端复用连接绑定和池路由。其余限制可省略。
// 首次入队确定保留期限，幂等重投复用原决定。提交端不指定重试策略。
type ProducerConfig struct {
	Binding         Binding
	Routing         task.Routing
	ResultRetention time.Duration
	DedupRetention  time.Duration
	MaxInputBytes   int64
	MaxOutputBytes  int64
}
