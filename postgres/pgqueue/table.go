package pgqueue

import (
	"context"
	"database/sql"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Table 在两端共用。Routing 复用池路由，List 只声明本池的未终结工作。
// 控制端和所有 Worker 复用查询定义与可见范围。单路由最少只投影 task_id、version。
type Table struct {
	// UniqueCandidates 仅供单路由查询显式启用有界领取。数据库约束必须保证
	// 每个业务任务只出现一次，投影字段始终有效。采样和预检仍校验全集。
	// 无法证明唯一性或含多对多联表的查询请保留默认严格校验。
	UniqueCandidates bool
	// ParallelClaims 仅适用于单路由、唯一候选且 Load 只读取并锁定本任务输入的表。
	// 显式开启后，独立额度领取使用可重复读和行锁，允许跳过另一事务正在领取的行。
	// 混合池优先保留常驻队首。无法证明额度独立或积压不足时回到整池可串行化事务。
	// 两端使用同一映射，要求直连或会话级连接池。
	ParallelClaims bool
	// SingleRowFinish 仅允许 Finish 依据本次结果条件更新本任务唯一业务行，不能有跨行约束、触发器或其他读写。
	// 显式开启后，提交用可重复读和任务行锁，默认仍为可串行化。管理事务不受影响。
	SingleRowFinish bool
	// RetryPriorityStep 每次确认重试时建议的降级量。零值保持原优先级，实际写回由 Finish 完成。
	RetryPriorityStep int
	Routing           task.Routing
	List              func(context.Context, protocol.QueueRef) (CandidateQuery, error) `json:"-"`
}

// WithParallelClaims 显式声明单路由候选唯一，且 Load 只锁定当前任务。
// 仅限直连或会话级连接池。Finish 的事务约束独立，默认仍可跨行写回。
func (t Table) WithParallelClaims() Table {
	t.UniqueCandidates, t.ParallelClaims = true, true
	return t
}

// SingleTable 从实际连接取得范围并声明唯一任务路由。两端分别使用自己的连接。
func SingleTable(ctx context.Context, b Binding, pool protocol.Pool, queue string, typ protocol.TaskType) (Table, error) {
	scope, err := Scope(ctx, b)
	if err != nil {
		return Table{}, err
	}
	r := task.Routing{Queue: protocol.QueueRef{Pool: pool, Scope: scope}, Routes: []protocol.Route{{Queue: queue, Type: typ}}}
	if _, err = routesFor(r, scope); err != nil {
		return Table{}, err
	}
	return Table{Routing: r}, nil
}

// CandidateQuery 是可信业务代码提供的单条只读参数化查询，参数由 SDK 绑定。
// task_id、version 为非空文本。可选 priority 为整数，weight 为正整数（默认 1，仅用于估算需求），ready_at、deadline 为带时区的时间，
// dedup_key 为文本，eligible 为布尔值。SQL 使用从 $1 开始的占位符，值放 Args。
// 多路由另提供 type_name、input_version、output_version。缺少必需列或路由不明时拒绝。
// 按队列隔离，包含延迟、退避和已过截止时间但未终结的工作。eligible 只描述业务依赖，
// 省略时为真，显式 NULL 拒绝。禁止自行分页、加锁、只查本机支持的类型或过滤 SDK 的占用。
// SDK 在借入的一致事务内执行，负责时间筛选、辅助表过滤、聚合和有序分页。
// 同一 SQL 在绑定期间须保持投影列及类型稳定，同一快照内须返回相同的候选事实。
// 只在内存中使用，不向日志、心跳或持久配置写入查询文本及参数。
type CandidateQuery struct {
	SQL  string `json:"-"`
	Args []any  `json:"-"`
}

// Row 由 SDK 从投影还原，补齐 Queue 及单路由 Type。TaskID 在队列内唯一，
// 新业务操作使用新 ID，同一操作的重试保持 ID。Version 保护原行的条件读写。
// SDK 按 Priority 降序、ReadyAt 升序、TaskID 文本字节序升序取下一页。
// 省略优先级按零处理，零就绪时间表示立即可领，零截止时间表示不限时。
type Row struct {
	Weight   int64
	Round    uint64 // 首轮为 1，人工重跑递增，自动重试不变。
	Queue    protocol.QueueRef
	TaskID   string
	Version  string
	Type     protocol.TaskType
	Priority int
	ReadyAt  time.Time
	DedupKey string
	Deadline time.Time
}

// Mapping 在同一处声明类型、输入加载和结果写入。控制端仅使用 Definition 和可选的过期 Finish。
// 执行端通过 tableworker.Bind 同时绑定 Mapping 和相同输入输出类型的业务处理器。
// Load 锁定并复核原行。两个回调只借用本次短事务，不提交或保留句柄，不产生外部副作用。
// error 表示本次事务须回滚，不转成永久拒绝。回滚后可重入，已有提交决定时不重复写入。
type Mapping[I, O any] struct {
	Definition task.Definition[I, O]
	Load       func(context.Context, *sql.Tx, Row) (I, LoadStatus, error)
	Finish     func(context.Context, *sql.Tx, Row, TableResult[O]) (WriteResult, error)
}

// LoadStatus 只有 Loaded 才允许交付输入。空值与未知值均回滚并报告契约错误。
// InvalidRow 终结原行并记录本次未领取决定，不创建尝试、不扣槽、不计业务失败。
type LoadStatus string

const (
	Loaded     LoadStatus = "loaded"
	RowChanged LoadStatus = "row_changed" // 不再匹配，放弃原候选，重读事实。
	InvalidRow LoadStatus = "invalid_row" // 永久无效，同事务以 InvalidInput 调用 Finish。
)

// ExecutionInfo 是数据库确认本次决定时的事实副本。时间取自任务库，DecidedAt 不代表事务已经提交。
type ExecutionInfo struct {
	Worker               protocol.WorkerID
	Attempt              int // 本轮实际执行序号，从 1 开始。
	StartedAt, DecidedAt time.Time
}

// TableResult 的 Outcome 是业务表应采用的决定，HandlerOutcome 仅在取得处理结果时有值。
// 未持有执行权时的坏行或过期工作以 Failed 和 Cause 复用 Finish，AttemptID 为空。
// 对已有尝试始终核验原执行权。只有 Succeeded 携带有效 Output。
// FailureCount 含本次拟确认的业务失败，只有 Retryable 才提供 RetryAt。
type TableResult[O any] struct {
	AttemptID      string
	Execution      *ExecutionInfo // 未领取即终结时为空，不包含令牌或连接信息。
	HandlerOutcome task.Outcome
	Outcome        task.Outcome
	Cause          task.FailureCause
	FailureCount   int
	RetryAt        time.Time
	NextPriority   int // 仅 Retryable 有效，同一事务写回业务表的 priority 列。
	Output         O
	ReasonCode     string
}

// WriteResult 只接受确定的业务决定。未知值、空值和临时冲突回滚。
// 仅 Written 保留 Finish 内的事务写入。其他明确结果回滚到回调前的保存点，不消耗失败次数。
// 持有执行权时 Written 对应 Applied，其余对应 Lost。无执行权时按队列、任务及原版本查证。
type WriteResult string

const (
	Written     WriteResult = "written"      // 原行仍匹配，退避可只记在辅助表。
	Superseded  WriteResult = "superseded"   // 仅废弃原版本，新版本重新参与筛选。
	AlreadyDone WriteResult = "already_done" // 领域已完成，阻止再领。
	RowCanceled WriteResult = "canceled"     // 领域已取消，阻止再领。
)

// Finalizer 是 SDK 生成的控制端过期写入绑定。控制端没有业务输出，也不运行处理器。
type Finalizer struct {
	typ    protocol.TaskType
	expire func(ctx context.Context, tx *sql.Tx, row Row, failureCount int) (WriteResult, error)
}
