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
	Routing task.Routing
	List    func(context.Context, protocol.QueueRef) (CandidateQuery, error) `json:"-"`
}

// CandidateQuery 是可信业务代码提供的单条只读参数化查询，参数由 SDK 绑定。
// task_id、version 为非空文本。可选 priority 为整数，weight 为正整数（默认 1，仅用于估算需求），ready_at、deadline 为带时区的时间，
// dedup_key 为文本，eligible 为布尔值。SQL 使用从 $1 开始的占位符，值放 Args。
// 多路由另提供 type_name、input_version、output_version。缺少必需列或路由不明时拒绝。
// 按队列隔离，包含延迟、退避和已过截止时间但未终结的工作。eligible 只描述业务依赖，
// 省略时为真，显式 NULL 拒绝。禁止自行分页、加锁、只查本机支持的类型或过滤 SDK 的占用。
// SDK 在借入的一致事务内执行，负责时间筛选、辅助表过滤、聚合和有序分页。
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

// Mapping 在同一处声明类型、输入加载和结果写入。控制端仅使用 Definition 和 Finish。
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

// TableResult 的 Outcome 是业务表应采用的决定，HandlerOutcome 仅在取得处理结果时有值。
// 未持有执行权时的坏行或过期工作以 Failed 和 Cause 复用 Finish，AttemptID 为空。
// 对已有尝试始终核验原执行权。只有 Succeeded 携带有效 Output。
// FailureCount 含本次拟确认的业务失败，只有 Retryable 才提供 RetryAt。
type TableResult[O any] struct {
	AttemptID      string
	HandlerOutcome task.Outcome
	Outcome        task.Outcome
	Cause          task.FailureCause
	FailureCount   int
	RetryAt        time.Time
	Output         O
	ReasonCode     string
}

// WriteResult 只接受确定的业务决定。未知值、空值和临时冲突回滚。
// 仅 Written 接受 TableResult。其他明确结果不写旧输出，不消耗失败次数。
// 持有执行权时 Written 对应 Applied，其余对应 Lost。无执行权时按队列、任务及原版本查证。
type WriteResult string

const (
	Written     WriteResult = "written"      // 原行仍匹配，退避可只记在辅助表。
	Superseded  WriteResult = "superseded"   // 仅废弃原版本，新版本重新参与筛选。
	AlreadyDone WriteResult = "already_done" // 领域已完成，阻止再领。
	RowCanceled WriteResult = "canceled"     // 领域已取消，阻止再领。
)

// BindFinalizerFunc 只提取映射的类型和 Finish，不要求控制进程装配 Load 或处理器。
//
// Deprecated: 新接入直接调用 BindFinalizer。
type BindFinalizerFunc[I, O any] func(Mapping[I, O]) (Finalizer, error)

// Finalizer 是 SDK 生成的控制端过期写入绑定。控制端没有业务输出，也不运行处理器。
type Finalizer struct {
	typ    protocol.TaskType
	expire func(ctx context.Context, tx *sql.Tx, row Row, failureCount int) (WriteResult, error)
}

// OpenTableSchedulerFunc 有截止时间时要求覆盖全部路由类型的 Finish，拒绝缺失、重复和空绑定。
// 提供授权、重试安排、采样、占用、恢复和维护。即使无 Worker 也可在同库事务内
// 终结过期工作。采样始终只读。仅在确实覆盖全部未终结类型时提供 Compatibility。
//
// Deprecated: 新接入直接调用 OpenTableScheduler。
type OpenTableSchedulerFunc func(context.Context, Binding, Table, ...Finalizer) (task.Scheduler, error)

// ActiveAttemptFunc 供需要展示处理中状态的项目只读查询。只返回有效尝试的非鉴权 ID。
// 无持有者不等于已完成，终态以业务表为准。查询失败不能视为空闲。
//
// Deprecated: 新接入直接调用 ActiveAttempt。
type ActiveAttemptFunc func(context.Context, Binding, task.Reference) (attemptID string, active bool, err error)
