# 任务源接入与常驻优先分配

**没有现成队列，选 PostgreSQL 标准队列。业务行就是工作项，且结果需要与业务状态同库提交，选已有表映射。** 已经有可靠任务服务的项目仍可直接接入原生接口。

两种入口都已实现。可以直接查看[两端装配与回调](../postgres/integration/fixture_test.go)、[共享断言](../task/tasktest/assert.go)和[六份任务全流程](../postgres/integration/lifecycle_test.go)。

## 1. 两种 PostgreSQL 接入方式

| 角色 | [标准队列](../postgres/pgqueue/roles.go) | [已有业务表](../postgres/pgqueue/table.go) |
| --- | --- | --- |
| 提交端 | `pgqueue.OpenProducer[I,O]` 一次取得类型化客户端。直接提交、查询、等待或取消 | 沿用原生产事务、业务去重与查询入口，不向标准队列重复投递 |
| 常驻服务 | `pgqueue.OpenScheduler` 只需连接绑定 | 单类型用 `pgqueue.OpenMappedScheduler`，自动复用映射中的 `Finish`。多类型用 `pgqueue.OpenTableScheduler` |
| Worker | `pgqueue.OpenWorker` 提供执行端，宿主用 `worker.Bind` 绑定处理器 | 单类型可直接用 [tableworker.OpenSingle](../postgres/pgqueue/tableworker/open.go)。单类型按需传入 `tableworker.Options`。多类型选择 `Bind` 和 `Open` |
| 业务交付 | 声明、处理函数和业务提交，无队列回调 | 一份共享 `List`，每种映射一组 `Load` 和 `Finish`。处理函数独立复用 |

### 项目首次装配

1. 宿主选择 PostgreSQL 驱动并注入 `*sql.DB`。用 [`pgqueue.Migrate(ctx, binding)`](../postgres/pgqueue/open.go) 显式安装或升级任务表，默认 schema 为 `spot_queue`。读取 `pgqueue.Scope(ctx, binding)` 返回的数据库标识填入 `Routing.Queue.Scope`。采用配套控制状态库时，另用 [`pgstate.Migrate`、`pgstate.Open`](../postgres/pgstate/store.go)，默认 schema 为 `spot_state`。迁移可重入，打开连接不会自动迁移。
2. 项目共享 [`task.Definition[I,O]`](../task/definition.go) 和 [`task.Routing`](../task/client.go)。业务操作用稳定 ID 区分，业务行版本保护条件读写，输入输出版本描述编码契约。各角色分别核对实际队列和池。
3. 常驻服务用 [`Engine.Run`](../engine/engine.go) 注入状态存储，将 `task.Scheduler` 交给 [`PoolDependencies.Queue`](../engine/pool.go)。首次 `ApplyPool` 可与 `Run` 并发进入，等待初始化成功、失败或上下文取消。无需自行轮询引擎是否就绪。
4. Worker 将执行端交给 [`Bindings.Tasks`](../worker/config.go)，另提供本机身份、构建信息、认证通道和业务依赖。常驻和竞价使用同一个处理器。已有表入口已经包含处理器，禁止再填 `Bindings.Handlers`。注册前拒绝空绑定、重复类型、无法执行的映射或未知路由。
5. SDK 只在内存中持有注入参数、查询及参数、回调和依赖。数据库连接、原始配置对象和密钥不进入任务表或控制消息。任务输入、结果和业务键属于会持久化的数据，请勿将密钥放入这些字段。

### 事务和连接边界

同一实际队列由数据库生成的范围标识和池共同定位。每个池使用一种入口。切换到另一种入口时，先为新队列安装独立 schema，再由宿主停止旧提交和领取，用 [`SwitchQueue`](../engine/switch.go) 确认排空或移交。移交本身由宿主执行。发布时移除任务类型还要声明已生效的 `ReleaseCheck.Allowed`，SDK 会从旧队列核对未完成工作，包含延迟和退避中的任务。

[共享事务](../postgres/pgqueue/internal/txqueue/db.go)通过池控制行串行化新增领取、授权和管理操作。执行写入排他锁定对应任务，不同任务可以同时执行。提交、释放和进度写入持有共享池锁。续期只能延长已有执行，无需等待整池领取。分配时把过期执行视为空槽前，先锁行复核是否有在途续期。领取、业务写回和托管管理事务使用可串行化隔离。只读采样与续租、进度、释放、提交查证使用可重复读，执行写入仍在事务内校验所有权。同一进程内多个连接池对同一队列的领取、授权与提交在取得快照前协调，最多一个新领取进入写队列。查证、续租和提交无需排在整批新领取之后。跨进程和外部事务仍由数据库行锁与隔离级别裁决。仅在明确回滚的序列化冲突、死锁或 `RowChanged` 后退避重试。单次操作最多进入业务回调 5 次，含首次执行。排队、进入回调前的争用重试和回调都受同一事务总时限约束。`SubmitTx` 借用宿主事务和隔离级别，宿主负责整笔提交、回滚和冲突重试。禁止在该事务内调用 `Wait`。

默认事务时限为 5 秒、样本有效期为 15 秒、执行租约为 60 秒。已有表单路由在数据库内聚合、校验全部未终结候选并按预留偏移取行。多路由使用游标每页取 256 行。未投影 deadline 时，维护周期仍清理失租与历史决定，跳过到期候选扫描。参见[持续负载记录](./sustained-load.md)。

### 标准队列

- 使用 `ProducerConfig` 提供连接和路由，按需限定输入输出大小及保留期限。传入任务声明直接取得 `Producer[I,O]`，不同类型可复用同一连接池。提交 `Request[I]` 时提供业务键和输入，`AvailableAt` 和 `Deadline` 可选。首次提交确定保留期限。
- 普通提交使用 `Submit`。同库业务写入与入队需要原子生效时，对同一客户端使用 `SubmitTx`，传入原事务和类型化请求。宿主负责提交、回滚，在事务提交后使用 `Reference`。响应丢失时沿用原键和输入。跨库投递仍由项目保证可靠送达。
- `Query` 查询一次，`Wait` 由 SDK 按有限退避等待终态。上下文超时只结束等待。停止任务要显式使用 `Cancel`，受理后仍以最终 `Outcome` 为准。`ResultIncompatible` 表示无法按当前版本解码，`ResultExpired` 表示结果已过保留期，均不自动重提。
- 只需要队列结果时保留引用即可。`Wait` 不提供业务表同步保证。进程重启后仍需恢复查询的项目应保存引用。结果必须和业务状态一起提交时优先选已有表入口。

### 已有表的三个回调

以文件校验为例。上传事务写入一条待校验记录。`TaskID` 标识一次逻辑操作，重试不变，新对象或算法版本需要重新计算时换 ID。所有领取者须遵守同库辅助表的执行权，切换前停掉会绕过它的旧消费者。

| 回调 | 项目只表达业务事实 | SDK 负责 |
| --- | --- | --- |
| `Table.List` | 按队列返回一条未终结记录的参数化查询，声明 ID、版本和可选的业务条件 | 执行查询、固定时点、过滤时间和辅助表状态、排序、翻页、聚合和常驻预留 |
| `Mapping.Load` | 用借入的短事务锁定并复核原行，返回类型化输入和 `LoadStatus` | 行变化时重选，永久无效时复用 `Finish`，成功授予执行权并提交后才调用处理器 |
| `Mapping.Finish` | 按原行及版本写入摘要、大小和业务状态，返回 `WriteResult` | 查原决定，核实执行权或未执行终结条件，在同一事务中记录决定、退避或终态并释放占用 |

**两个进程共用同一份映射定义。** 使用 `pgqueue.Mapping[I,O]` 描述任务。单类型的 `OpenMappedScheduler` 只使用类型和 `Finish`，控制进程可省略 `Load`。`OpenSingle` 接收同一映射和处理器，返回值直接放入 `worker.Bindings.Tasks`。不要重复传入 `Handlers`。

多类型用 `pgqueue.BindFinalizer` 给每个类型绑定过期写回，再交给 `OpenTableScheduler`。当整个池都没有截止时间时，可直接用不带终结绑定的 `OpenTableScheduler`。此模式下控制端发现非空 `deadline` 会拒绝该组候选。

**权限变化。** 常驻服务没有在线 Worker 时也要终结过期任务，因此数据库账号须能执行 `Finish` 中的过期分支。该分支不接触处理器和业务输出。两端均须在 SDK 借出的同一事务中完成条件写入，不得自行提交、回滚、保留句柄或直接发送外部通知。回滚后回调可能重入，已提交的决定直接重放。

**候选查询约定。** `List` 接收上下文和 `QueueRef`，返回 `CandidateQuery`。由受信任的业务代码提供单条只读查询，值用从 `$1` 开始的占位符和独立的 `Args` 传递。查询返回该池每个未终结操作的一条记录，覆盖所有竞争路由，包括暂不可领和已过截止时间的工作。不要在业务查询中添加分页、行锁、当前 Worker 的类型过滤或辅助表过滤。项目仍负责业务范围和两个数据库账号的可见性核对。 单路由在同一次事务中可能执行该查询两次，要求相同快照和参数得到稳定的候选集合与顺序。不要依赖随机函数或逐行变化的时钟。

| 投影列 | 含义及默认值 |
| --- | --- |
| `task_id`、`version` | 必需，非空文本。同一队列中的任务 ID 唯一。单路由最简查询只需这两列 |
| `type_name`、`input_version`、`output_version` | 多路由必需，关联完整类型。单路由由 SDK 补齐 |
| `priority`、`ready_at`、`deadline` | 整数优先级默认 0，带时区的就绪和截止时间默认立即可领、无截止 |
| `eligible`、`dedup_key` | 前者为业务依赖是否就绪，省略时为真，不接受空值。后者为可选业务键 |
| `weight` | 正整数，默认 1。影响需求估算，不改变任务顺序、单次占槽数和实际可领条数 |

SDK 按优先级降序、就绪时间升序、ID 文本字节序升序分页。分页和时间过滤由同一次读取统一控制，不能根据第一批过滤后的空集推断零需求。只读采样和试算不调用 `Load` 或 `Finish`。缩减任务版本时，只有能核实全部未终结类型才能提供兼容性证据。

**计数和边界。** 一种映射需要三个业务回调，两种独立映射共享查询时共五个位置。计数不含处理器、原生产事务和迁移。需要展示执行中状态时，可通过 `pgqueue.ActiveAttempt` 只读核对当前有效尝试。无持有者也可能在等待或退避，终态以业务表为准。修改业务行不能自动中断运行中的处理器。

### 无法执行时如何收尾

| 情况 | SDK 的决定 |
| --- | --- |
| `Loaded` | 按正常领取进入处理器。输入的合法零值也可交付 |
| `RowChanged` | 放弃本次候选，重读分配事实。不记失败，不覆盖新版本 |
| `InvalidRow` | 在原短事务内用 `Failed` 和 `InvalidInput` 调用 `Finish`。不创造执行尝试。原领取返回 `NotApplied` 与 `CandidateFinalized`，下一次申请可继续处理其他行 |
| 已取得执行权后永久解码失败、结果无法编码 | 骨架分别以 `InvalidInput` 或 `InvalidOutput` 按原执行条件提交失败。解码失败不进入处理器，输出失败不重跑处理器 |
| 首次领取前已过期、最早可领时间或下次退避时间不早于截止 | `Failed` 与 `DeadlineExceeded`，不再调度。标准队列记录终态，已有表使用相同的 `Finish` |
| 临时数据库故障或未知回调值 | 回滚并报告错误。仅确定回滚的存储冲突允许有界重试，提交不明先查证 |

[`Maintain`](../task/recovery.go) 由常驻服务按批次驱动。即使零 Worker，仍能回收失租、处理等待依赖或退避中的过期任务。有效执行存在时禁止并行写终态。无执行权的终结须在同库事务中核实没有有效持有者，按队列、任务和原版本查证，`AttemptID` 为空。有执行权时保留原尝试。`HandlerOutcome` 仅在获得处理器结果时存在，业务写回以 `Outcome` 为准，只有成功才读输出。

`TableResult.Execution` 由 SDK 从有效尝试和事务时间生成，包含 `Worker`（含来源）、本轮序号 `Attempt`、`StartedAt` 与 `DecidedAt`。它不含执行凭据。未领取即终结时为 `nil`。决定时间不能证明事务已提交，外部副作用仍需等提交确认。

| `Finish` 结果 | 行与任务的后续处理 |
| --- | --- |
| `Written` | 原行仍匹配，接受实际决定。重试时可只确认原行，辅助表负责下次时间 |
| `Superseded` | 放弃原版本，不发布旧结果，新版本可重新参与筛选 |
| `AlreadyDone` 或 `RowCanceled` | 领域已完成或取消，阻止再次领取，不覆盖领域结果 |

有执行权时，`Written` 对应 `Applied`，其余三种明确结果对应 `Lost`。无执行权时只记录领域和队列决定，不能把终结成功当成领取成功。零行更新不等于取消，原因不确定时回滚。

SDK 为每次已有表 `Finish` 建立事务保存点。只有 `Written` 保留该回调的数据库变更。其他明确裁决回滚回调内的全部业务写入，外层事务继续保存 SDK 裁决。无效输入和领取前过期也遵守此规则。保存点不能撤销外部操作或序列号分配。业务仍须先锁定并复核版本，`Load` 只读取和锁定原行。

### 重试在池级决定

[`PoolConfig.Retry`](../engine/pool.go) 是两种 PostgreSQL 入口唯一的业务重试配置。默认在第 3 次确认业务失败时耗尽预算，初始退避 1 秒，逐次翻倍，上限 1 分钟。关闭业务重试可设 `MaxAttempts=1`。原生任务源默认自行决定重试，不叠加池策略。

- SDK 在整池授权里发布已经计算的 [`RetryDelays`](../task/admission.go)。两种 PostgreSQL 入口均启用 `UsesRetryPlan`，单来源也需先安装授权。缺少安排时拒绝新增领取，非 nil 的空切片表示不重试。严格混合池还执行常驻优先。
- 两条路径都在首次成功授予执行权时固定重试安排及其来源版本，后续领取仍核对当时有效的最新授权。池策略更新须换版，新安排仅影响此后首次取得执行权的任务。重领、换机、常驻和竞价版本不同均沿用原决定。提交端和 Worker 没有覆盖入口。
- 默认策略下，连续可重试失败的前两次分别退避 1 秒、2 秒，第三次 `HandlerOutcome` 仍为 `Retryable`，`Outcome` 为 `Failed`。只有已提交的业务失败计入 `FailureCount`。`Attempts` 统计实际授予的尝试，失租会增加尝试数，不消耗失败预算。业务截止优先于再次重试。

需要固定阶梯时可给 `Retry.Delays` 写入一组正间隔。例如 30 秒、2 分钟、10 分钟对应最多 4 次尝试。此时省略 `InitialBackoff` 和 `MaxBackoff`，`MaxAttempts` 可省略，也可显式指定至少 4 次。填 9 时第 3 至第 8 个重试间隔都用 10 分钟。按错误码设置的 `RetryByCode` 也沿用最后一个间隔，计数仍在同一轮任务内共享。

池可用 `RetryByCode` 为可公开的错误码指定不同的最大尝试次数和退避时间。未命中时使用 `Retry`。同一轮的累计失败次数在不同错误码间共享，首次授予执行权时冻结计划，更新池配置不会改变在途任务的预算。本机资源不足应归还任务，不走业务失败重试。

### 已有表的批量查询与接管

`InspectMany` 在同一只读快照中查询一页任务，最多传入 1000 个 ID，按 ID 返回状态。未登记的 ID 返回 `Recorded=false`。只补充展示字段时可先查询业务页再批量合并。调用方若需按执行人和任务聚合，可通过 `Running` 逐页取得有效执行，每页最多 200 条，首次 before 为零，后续传上一页最后一条的 Sequence。两次翻页之间执行权可能变化。

[AdoptTx、RescheduleTx、WaitCanceled](../postgres/pgqueue/operations.go) 配合原有管理事务使用。参见[真实 PostgreSQL 用例](../postgres/integration/operations_test.go)。

- 首次接管先停止旧领取、清空旧租约。未处理任务无需初始化。需要延续退避与失败次数时调用 `AdoptTx` 传入 `PriorState`。历史失败或取消可传入相应终态，再按第 1 轮调用 `RetryTx`。恢复同一份事实可重放，已经有尝试或状态不一致时拒绝覆盖。导入不伪造历史执行。
- 要重置失败预算，先调用 [RestartTx](../postgres/pgqueue/manager.go)，随后在同一事务条件更新业务行。允许待执行、退避、失败和已取消任务。未登记按隐式第 1 轮处理，重开后进入第 2 轮。SDK 无法自行判断未登记的业务行是否存在、是否成功，业务更新影响零行时必须回滚。已成功、在途或轮次不符时拒绝重开。用 `errors.Is(err, pgqueue.ErrConflict)` 判断冲突，`errors.As` 提取 `*pgqueue.ManagementConflict` 的 Round 和 Reason。新一轮重新获取重试策略，旧尝试和原请求决定保持可查。
- 调整等待时间时先调用 `RescheduleTx`，再在同一事务更新业务条件。零时间解除 SDK 退避，原表 `ready_at` 和 `eligible` 仍生效。在途、已取消、已终结或轮次不符时拒绝修改。
- 取消事务提交后，在带期限的上下文中调用 `WaitCanceled`。它等待指定轮取消终态，不能证明外部写入已经停止。若需删除原始输入，业务方还需确认外部操作已退出且不会重开该任务。

### 已有表的取消、重跑与进度

只有一次管理操作时优先使用 [TableManager 的便捷方法](../postgres/pgqueue/change.go)。`Cancel`、`Reschedule` 保留原轮次，`Restart`、`Retry` 成功返回新轮次，`Adopt` 返回 1。每个方法在同一可串行化事务中先核实 SDK 条件，再调用业务方的 `RowUpdate`。回调可操作多表，最后返回针对该任务的条件更新结果。只允许命中一行，零行和多行都以 `ManagementConflict` 的 `row_mismatch` 整体回滚。回调须支持重试和重复请求，业务方负责版本、状态和操作幂等条件。事务内禁止外部副作用。

失败返回轮次 0。需要请求幂等时，用 `mgr.WithRequest(requestID, paramsKey)` 返回的副本调用托管操作。`paramsKey` 是业务条件和目标值的稳定标识，不含凭据。请求号在池内唯一。重复请求返回原轮次，不重放业务写入。操作、任务、轮次或参数不同会产生 `request_mismatch`。回执和业务写入同事务提交，回滚不会占用请求号。GORM 可用 `pgqueue.Affected(result.RowsAffected, result.Error)` 返回结果。

遇到 `ErrCommitUnknown` 时用正常连接调用 `mgr.Receipt(ctx, requestID)`。未查到可能仍在途，只能沿用相同请求及参数重试。回执默认不自动删除。未指定请求号时须核对 SDK 轮次和业务操作记录。若一个宿主事务需要组合多个操作，继续用下方 Tx 方法。可参考[并发管理测试](../postgres/integration/change_test.go)和[真实提交后丢失回执](../postgres/integration/receipt_test.go)。

历史查询的每条 `AttemptInfo` 提供 `EndReason`、`ReasonCode`、`FailureCount`、`RetryAt` 和 `Duration()`。确认提交时记录当次公开业务码，后续成功或人工解除退避不会改写旧决定。没有起止时间时耗时为零。旧记录缺少的原因码留空，不需要迁移表结构。

[TableManager](../postgres/pgqueue/manager.go) 按实际队列范围绑定。业务方仍用原表判断任务是否存在和业务结果。`Inspect` 返回执行状态、当前轮次、持有者和进度，未产生 SDK 记录时 `Recorded=false`，初始轮次为 1。`History` 按尝试序号倒序翻页，不暴露执行凭据。升级前的历史尝试可能缺少起止时间，新增序号不能还原旧数据的真实先后。

1. 在开始领域更新的同库事务内，先调用 `CancelTx` 并传入任务 ID 和预期轮次，再按业务行版本写入取消状态。业务条件不满足时回滚整笔事务。提交后 SDK 阻止领取并通知在途处理器。取消由该事务落业务状态，迟到提交不会再调用 `Finish` 覆盖它。
2. 在途尝试归还、完成撤销或失租回收后，才允许重跑。业务方先调用 `RetryTx`，再在同一事务中更新原行版本、清理旧结果引用并恢复可领状态。仅允许失败或已取消的轮次，重复操作及旧轮次请求返回 `ErrConflict`。提交失败须重新查证后再决定是否重试。
3. 人工重跑使用相同的 `TaskID`，`Row.Round` 加一，进度、失败次数和退避计划重新计算。自动重试保持同一轮次。成功后如需以新输入重新计算，提交新的逻辑任务。
4. 处理器通过 `worker.ExecutionFrom(ctx)` 读取工作目录和 `Report`，并响应上下文取消。外部文件按尝试隔离，业务只在有效的 `Finish` 事务中发布引用。未被引用的文件按业务保留策略清理。

[事务测试](../postgres/integration/manager_test.go)覆盖取消与重跑回滚、旧提交和翻页。[长任务测试](../postgres/integration/artifacts_test.go)覆盖在途取消、等待续期和多产物提交。

### 运行成本与保留范围

已有表默认全量校验未终结候选。单路由由 PostgreSQL 聚合，多路由按顺序分页。高频领取可在下列条件全部满足时设置 `Table.UniqueCandidates = true`。

- 单路由，查询只返回一行对应一个任务。数据库约束保证 ID 唯一、字段合法、路由不变。联表可能放大行数或投影值未经约束时保留默认模式。
- 可以按优先级倒序、就绪时间正序且 NULL 在前、任务 ID 的 C 排序规则正序建立匹配索引。常量排序项可省略。请用实际查询检查执行计划。限制返回行数不能保证数据库只扫描这些行。
- 切换前用迁移账号执行 `pgqueue.Migrate` 至 007，再调用 `pgqueue.Preflight(ctx, binding, table)`。只读校验迁移记录、队列范围、投影和当前候选全集。不会验证未来行、业务回调或 Worker 写权限，仍须执行真实的加载与提交测试。

单次领取读取有效常驻总额度加一条就绪行。即使常驻尚未发请求，竞价也只能从预留之后领取。前缀超过 4096 行时回到完整路径。快速查询在该领取事务内关闭 JIT，连接归还后恢复。调度采样、授权复核、过期维护和多路由不使用截断计数。显式投影缓存字段映射，授权在持有池锁并核对队列和版本后使用独立副本。候选、参数、占用、预留、时间与本次裁决重新读取或计算。改变查询对应的列类型或结构后须重建绑定。

空领决定保护至请求有效期与记录时间中较晚者之后 24 小时。新建的纯查证记录按当前同会话授权截止时间和记录时间中较晚者计算。每次维护独立清理至多 4096 条过期决定。已授予执行、终态、管理回执和升级前没有清理时间的旧记录保留。参见[并发实测](sustained-load.md)。

列表先按 Worker 过滤再翻页可用 `RunningByWorker`，传入完整 Worker 身份集合。直接联表可从 `RuntimeView()` 取得经校验、带 schema 的视图名，队列范围、命名空间、池名和任务 ID 仍需逐项匹配。

### 旧接口迁移对照

| 原接入方式 | 当前接入方式 |
| --- | --- |
| `OpenProducerFunc` 后用 `ClientForFunc` 再绑定，事务借用 `WithTx` | `pgqueue.OpenProducer[I,O]` 接收一份 `ProducerConfig` 和声明，返回的客户端直接支持 `SubmitTx` 和 `Wait` |
| `SubmissionPolicy.Retry`、`Table.Retry` | 删除两处设置。`PoolConfig.Retry` 只填一次。首次入队只确定保留规则，两种队列在首次领取时统一固定重试安排 |
| `ListRowsFunc` 读取 `Scan.After`、`Limit` 后返回 `[]Row` | `Table.List` 只返回 `CandidateQuery`。保留业务筛选和字段映射，将未满足依赖的工作以 `eligible=false` 返回 |
| `Load` 的布尔返回值 | 改成 `Loaded`、`RowChanged` 或 `InvalidRow`。临时存储故障仍返回错误 |
| `BindTableFunc` 和 `worker.Bind` 各绑一次 | 将声明放进 `Mapping`，执行端一次调用 `tableworker.Bind`。`tableworker.Open` 交付执行端，移除另行传入的 `Handlers` |
| 控制端只用列表，`Finish` 假设始终存在执行 ID | 控制端增加 `pgqueue.BindFinalizer` 产生的绑定。`Finish` 兼容无执行 ID 的异常终结，核对控制端数据库写权限 |
| 自有任务源实现了可选 `ReclaimExpired` | 如使用 SDK 定期维护，改用 `Maintain` 并分别报告收回的执行与已终结的过期任务。仅实现 `Claim`、`Commit` 的原生接入保持不变 |

### 其他已有任务系统

保留两方法 [`TaskSource`](../task/source.go) 和按需启用的 [`Scheduler`](../task/scheduler.go)。下表统计适配器跨角色的不同方法，假设没有后台缓冲，已有可靠的执行权保护、幂等确认和最终恢复。不同对象分别核实各自的 `Scope`。一个对象提供多项控制能力时只需实现一次。

| 使用场景 | Worker 端 | 常驻服务端 | 方法数 |
| --- | --- | --- | --- |
| 单一来源，固定容量 | `Claim`、`Commit` | 可省略 | 2 |
| 零常驻，竞价按需求从零伸缩 | 同上 | `Scope`、`Sample` | 4 |
| 严格混合，固定需求 | `Claim`、`Commit`、`Capabilities` | `Scope`、`ApplyAdmission` | 5 |
| 严格混合，按需伸缩 | `Claim`、`Commit`、`Capabilities` | `Scope`、`Sample`、`ApplyAdmission` | 6 |

控制端逐项核对 `Scope`。样本还须回显 `Queue` 与 `SampleID`。简易单来源适配器在领取时核实会话范围。独立缓冲必须能停领并移交，租约续期、主动归还、提交查证、过期恢复按实际需要补充。仅支持限制预取的来源须显式选用 `BoundedPrefetch`，允许控制指令生效前的短时竞争。

## 2. 严格模式的一次领取

1. 引擎通过 [`AdmissionRequest`](../task/admission.go) 提交整池授权和 SDK 的 `Review`。在授权事务内校验版本、范围、条目和预留，核实回执后才下发许可。未变化的授权保留版本，控制权易主须重签。
2. 骨架把 [`DecideFunc`](../task/dispatch.go) 绑定到本次会话、权限、路由和领取上限，随 `ClaimRequest` 或新增预取请求交给适配器。该函数只在实际分配进程内使用，不能经网络传递。远程队列要在能原子分配的一端接入规则。
3. 两种 PostgreSQL 入口均先核实实际范围，再按 `ClaimKey` 查证原会话和请求号，核对重放内容，命中时复用原决定。`LookupOnly` 不新增领取，旧授权撤销后仍能查证。没有记录且迟到请求仍可能生效时返回 `Unknown`。
4. 对新领取，适配器按业务顺序读取 `DispatchFacts`。实际授权、候选段、队列占用、常驻领取进展和预留必须来自同一事务。读集要覆盖所有竞争路由，不得把任意第一页当作完整事实。
5. SDK 检查条目版本、指令、期限与路由权限，计算可匹配的常驻空槽和竞价余额。依据 `DispatchPlan` 读取候选，在同一事务中有条件地写入请求决定、预留、占用和领取进展。仅保护常驻时可提交预留和未领取决定。错误、授权无效或事实不全时不得改写预留和占用。
6. 事务 `Committed` 与取得执行权是两个判断。只有提交成功且领取为 `Applied` 才交出新执行。已确认回滚的 `Conflict` 由 SDK 有界重试，从原请求查证重新开始。`Uncertain` 保留原请求与本地占位。禁止重跑处理器。
7. 按原执行身份查提交决定，校验当前凭据和有效期后分别办理续期、归还或提交。续期响应丢失时，`Renewal` 复用同一号和原凭据，返回仍有效的决定，不得再次延长租约。降额不使原执行失权。

直接接入原生任务系统时，适配器自行兑现以上语义。标准队列和业务表入口由 PostgreSQL 模块提供存储部分。

### 没有任何领取请求时

存在常驻的严格池由引擎按 `ResidentCheckInterval` 主动复核，不依赖 Worker 发起 `Claim`。即使没有新授权，同版复核也可以依据兼容积压和可用槽建立首次预留。只读采样和 `Preview` 不写预留。只有真实的新领取推进 `ResidentProgress.Sequence`，心跳与续发不会重置等待。

达到超时条件后，引擎依据回执的 `Stalled` 生成附有 `IfStalled` 的新版授权。存储事务重新核实原会话、进展、空槽和匹配积压。若已恢复消费或任务已经消失，则拒绝过时撤权并重新评估。确认撤权后才释放容量并补位。

### 两种占用分别判断

[`UsageBySession`](../task/dispatch.go) 只汇总队列实际持有的执行。任务源从同一快照生成 [`Demand`](../task/demand.go) 的分组和 `Included`。点名会话的非 nil 空切片表示已核实为零，缺键或 nil 表示未知。`Candidates` 是 `Members` 的子集，不重复计量。

[`protocol.Occupancy`](../protocol/heartbeat.go) 只用于本地限流、停领与排空。提交已落库但响应丢失时，队列需求和收尾量同时减少，Worker 仍保留待查证占用。禁止由心跳反推队列余额。

## 3. 验收场景

下表列出契约预期。纯分配规则由[领取裁决测试](../task/dispatch_test.go)覆盖，存储行为和整池验收见[第三阶段验证记录](./implementation-plan.md#第三阶段验证记录)。

| 输入或事件 | 预期 |
| --- | --- |
| 零 Worker，未领取的业务行截止时间已过 | 常驻端只执行一次有效过期写入，不购机，不伪造尝试 |
| 永久坏行排在好行前面 | 复用 `Finish` 终结坏行，下一次仍可领取好行。临时故障不能变成永久失败 |
| 新版策略只允许一次，旧任务已按三次取得授权 | 旧任务沿用原安排，首次领取的新任务遵守新版 |
| 业务表的第一批候选全部已被持有，第二批有 1 份就绪 | 继续查询，不能把第一页过滤后的空集当成零需求 |
| 表映射和业务函数的输入输出类型不一致 | 同一泛型绑定在编译期拒绝。跨进程编码兼容性仍需样本验证 |
| 领取时行版本为 17，写回时已变成 18 | 旧输出不能覆盖新版本。明确失效时关闭原尝试，不扣业务失败次数 |
| 可重试失败两次，期间发生一次节点失租，随后第三次业务失败 | 默认预算下第三次确认失败时终结。失租不增加次数 |
| 同一路由 5 份可领、常驻空 2 槽、竞价上限 4、已占 1，竞价空槽充足 | 两个竞价 Worker 并发请求合计最多新增 3 份。普通单次领取至多 1 份 |
| A、B 各有 1 份任务，常驻仅有 1 个共享槽且都兼容，A 排在前面 | 预留 A。兼容 B 且有额度的竞价可领 B，共享槽不能抵扣两次 |
| 常驻只支持 A，积压为 2 份 B，竞价候选支持 B 且每台 2 槽 | A 的空槽不抵扣 B。其他条件允许时购 1 台。无兼容候选则报告阻塞 |
| 1 个常驻空槽、1 份兼容任务、没有任何领取请求 | 授权复核开始计时。超时条件仍成立时撤权补位，若复核前已领取则不得误撤 |
| 提交已落库，原进程仍在等响应 | 队列不再计入该执行，本地查证未完成前不允许回收 |
| 同号续期已轮换凭据，响应丢失 | 复用原续期决定，不能再延长一次。已失权时不得恢复执行 |
| 整池从 41 版升至 42 版，仅撤销甲的授权 | 甲不能新增，仍可查 41 版的原请求。乙的未变授权按最新整池余额判断 |
| 采样范围与实际队列不同，返回新鲜的零需求 | 拒绝样本，不按零需求缩容 |
| 没有在线 Worker，旧队列仍有 1 份延迟重试 | 依赖退役不能证明排空。禁止用普通更新切换到新队列 |

同一范围内换连接使用 `ApplyPool`，等待 `Retirement.Done` 后再关闭旧依赖。跨范围使用 [`SwitchQueue`](../engine/queue.go)，冻结旧提交和领取，提供完整排空或移交证据。宿主从 [`Inspect`](../engine/management.go) 取得旧范围与修订号，响应丢失时核对最近一次队列操作标识。

缩减处理能力时由发布方核实仍允许提交的版本，队列提供未终结版本。缺少队列核对能力时由发布方补齐[兼容性证据](../deploy/deployment.go)。

## 后台运行状态与分页

[迁移 005](../postgres/pgqueue/migrations/005_task_runtime.sql) 在任务 schema 创建只读视图 `task_runtime`。[迁移 006](../postgres/pgqueue/migrations/006_runtime_expiry.sql) 按数据库时间排除已过期的执行者。该视图同时支持内置队列和已有表。以下查询把未登记的业务行保留为原有状态，筛选后再统计和分页。请使用实际的任务 schema 和业务表名，范围、池和过滤条件按参数绑定。

```sql
SELECT b.id, coalesce(r.status, b.status) AS status, r.worker_id, r.stage,
       r.attempts, r.failure_count, r.retry_at, count(*) OVER () AS total_rows
FROM exports b
LEFT JOIN spot_queue.task_runtime r
  ON r.queue_scope = $1 AND r.namespace = $2 AND r.pool_name = $3
 AND r.task_id = b.id::text
WHERE coalesce(r.status, b.status) = $4
ORDER BY b.id
LIMIT $5 OFFSET $6
```

- `status` 包含 pending、running、reclaim_pending、backoff、cancel_pending、succeeded、failed、canceled。pending 仅说明 SDK 尚未记录在途或终态，实际能否领取还受业务条件、就绪时间、截止时间和授权限制。旧系统如有更细的待处理状态，按业务优先级合并。 `TableStatus.Status` 使用相同状态名。`reclaim_pending` 表示执行权已失效、旧占用尚未清理，此时没有有效执行者，仍不可重开或重领。取消收尾优先显示 `cancel_pending`。
- `round` 为当前轮次，`attempts` 为本轮实际授予次数，`failure_count` 只计业务失败。处于执行中时可读 `attempt_id`、`worker_id`、`worker_source`、`started_at` 及进度字段 `stage`、`completed`、`total`、`unit`。执行结束后不显示上一次的 Worker 和进度。
- 视图不暴露领取凭据、输入、输出和内部 JSON。它包含同一 schema 的多个池，授权范围由宿主控制。仅需列表的后台可只授予视图查询权限。参考[真实数据库测试](../postgres/integration/runtime_view_test.go)。

## 步骤 70–77 的升级和边界

先在任务库运行 `pgqueue.Migrate`。迁移 008 为 control 增加授权标识生成列，并增加按池和完整会话索引的 claim_lanes。迁移会锁定控制表，已有部署应先验证迁移窗口。调度端和 Worker 都升级完成后再启用并行路径。已有表可用 `pgqueue.Preflight` 检查迁移版本和候选投影。调度 SDK、Worker 及数据库连接仍在宿主进程内，凭据只由宿主注入。

| 选项 | 宿主必须保证 | SDK 行为 |
|---|---|---|
| UniqueCandidates | 一个任务只出现一次，投影始终合法且只有单路由，建议用唯一约束和与候选排序一致的索引 | 领取和复核只读取足以决定常驻预留及下一次领取的候选行。复核取新旧授权需求中的较大值。采样与预检仍校验全集 |
| ParallelClaims | 同时启用 UniqueCandidates。Load 只锁定和核对本任务输入，可回滚重入。业务接受并行时跳过其他事务正领取的行。数据库直连或提供会话级连接池，不能使用事务级连接代理 | 单来源独立授权可按会话并行，采用可重复读、共享控制锁、会话行和任务锁。控制端在获取可串行化快照前借用专属连接排队，结束即解锁，解锁异常丢弃连接 |
| SingleRowFinish | Finish 只根据执行结果、版本和本任务唯一行业务状态做条件更新，无跨行判断、触发器或其他表写入 | 执行结果提交使用可重复读，先独占任务，核验尝试、令牌、版本、取消和租约。在同一事务提交业务结果、执行和任务状态。跨行或多表写入保留默认可串行化事务 |
| RetryPriorityStep | 非负。业务表支持可降低的数值优先级 | 每次决定重试时将下一优先级放入 TableResult.NextPriority，当前优先级减去步长，最低为 Go int 下界。由 Finish 在同一版本条件下写入。零值保持当前优先级 |

默认关闭并行领取与单行提交。混合池、共享竞价额度、路由限额、停滞预留、未归属的历史占用和正在排空的会话不会走独立额度路径。此时领取保留整池事务，竞价 Worker 只能取得常驻预留之外的任务。续租、原请求查证和结果查证仍按原身份执行。SDK 不推断业务 SQL 能否满足上述约束。启用前必须由接入方核实。单路由全量聚合在本事务内关闭并行查询，避免大型元数据哈希表占满数据库容器的共享内存。

`WithRequest` 的托管管理操作丢失提交回执后，SDK 在调用上下文有效时自动查证一次。只有完整指纹、操作、任务和轮次均匹配才返回成功。无法确定仍返回 `ErrCommitUnknown`，可以查询 Receipt 并使用原请求重试。SDK 不自动重放未知结果的业务回调。批量迁移使用 `AdoptBatchTx`，调用方控制与领域表相同的事务边界。
