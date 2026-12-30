# 竞价节点管理引擎第一期实施计划

**步骤 01–12 和 14–69 已实现。** 两种任务源使用真实 PostgreSQL 回归，腾讯云适配器和独立 Worker 使用离线平台联调。步骤 13 的单台联调代码已就绪，付费验收待执行。

调度核心包括[路由匹配](../internal/matching/allocate.go)、[授权复核](../task/review.go)、[领取裁决](../task/decide.go)、[容量规划](../engine/internal/planner/plan.go)和[伸缩窗口与预算](../engine/scaling.go)。两种 PostgreSQL 入口通过[共享事务](../postgres/pgqueue/internal/txqueue/db.go)调用相同规则。

| 阶段 | 顺序与依赖 | 阶段结束时能验证什么 |
| --- | --- | --- |
| 一、调度试算 | 01 → 02、03 | 对同一组路由和占用，领取、扩容、恢复、试排使用一致的匹配规则 |
| 二、两端运行 | 02 → 04、05，03–05 → 06 | 本地嵌入式引擎控制两类 Worker，能执行、停领、查证和排空 |
| 三、一致性与恢复 | 07、08 可分别推进，08 → 09、10，07、09、10 和 06 汇合到 11 | 两种 PostgreSQL 入口通过同一组任务与故障验收 |
| 四、腾讯云部署 | 12 → 13，联调复用 11 | 一台受管竞价实例可从创建走到业务执行和确认释放 |
| 五、业务接入优化 | 14–21，与实机验收独立 | 控制端接管、竞价维护、长任务取消和重跑、跨池隔离、制品安装与资源不足恢复 |

## 一、调度试算

### 01　先完成共享槽位匹配

- [x] 在 [`internal/matching`](../internal/matching/match.go) 新增 `match_test.go`，先写表驱动用例。A、B 代表两条完整路由，需求和成员按表内顺序输入。
- [x] 按 `MatchFunc` 签名实现纯函数。先校验路由、计数和占用，再对剩余容量分配。用计数表示需求，大积压不逐份展开。每轮先最大化承接量，同等可行时按需求和成员顺序稳定选择。
- [x] 对小规模输入枚举可行分配，与实际承接总量对照。逐条断言分配量与未满足量之和等于输入，成员总槽和类型上限均未超出，输入未被修改。

| 用例 | 待分配需求 | 成员和已有占用 | 预期 |
| --- | --- | --- | --- |
| 避免抢占专用槽 | A×1、B×1 | 甲 1 槽接 A/B，乙 1 槽只接 A | 甲接 B，乙接 A，无缺口 |
| 共享空槽只用一次 | A×1、B×1 | 甲 1 槽接 A/B | 甲接 A，剩 B×1，重复运行结果一致 |
| 占用只扣一次 | A×2 | 甲 2 槽，已占 A×1 | 新接 A×1，剩 A×1 |
| 跨路由类型限额 | 同类型不同分区各 1 份 | 甲 2 槽，支持两分区，该类型总限额 1 | 只接第一份 |
| 不兼容与非法输入 | A×1，另测负数 | 仅支持另一输出版本 | 前者保留缺口，后者报错 |

### 02　把常驻优先落到每次领取

- [x] 在 [`task/admission.go`](../task/admission.go) 对应的实现和测试中覆盖 `ReviewFunc`。核实队列、池、代次、版本和有效期。首次授权即检查常驻等待，心跳与同版重放不延后期限。超时后用 `IfStalled` 复核，撤权确认后才准补位。撤权前若常驻已领取，旧条件必须失效。
- [x] 在 [`task/dispatch.go`](../task/dispatch.go) 旁实现 `DecideFunc` 的绑定与裁决。用同一事务的 `DispatchFacts` 先保护兼容常驻任务，再限制竞价的全池、路由及会话余额。返回具体 `PickRange`，普通 `Claim` 最多一份。读集不全、许可过期或版本冲突不得新增占用。
- [x] 验收时让竞价先发请求。5 份可领、2 个常驻空槽、竞价总额 4 且已占 1，其余限制充足。每次重读后竞价合计最多新增 3 份，前两份留给常驻。另测仅剩 1 份且有 1 个兼容常驻空槽，旧竞价额度再高也不能抢走。

### 03　把容量决定与云操作分开

- [x] 在 [`engine/internal/planner`](../engine/internal/planner/capacity.go) 实现 `Plan` 并新增 `capacity_test.go`。固定同一样本已计入的执行，依次匹配常驻、就绪竞价、已核实的在途容量。分别断言 `SpotQuota`、`MissingSlots`、`Create`、`Resume`、`Drain` 和阻塞原因。
- [x] 在 `engine` 校验池上限、保底、时间窗口、候选和采购预算。用固定时点推进测试。只有试排模拟可以提前扣除候选收尾量，真实决定要等确认停领后重新采样。规则见[混合调度](./mixed-scheduling.md)。

以下算例均为单路由、每槽目标积压 1、每台竞价 2 槽、零保底，相关窗口和预算允许动作。

| 输入 | 预期决定 |
| --- | --- |
| 零常驻，5 份待领，无竞价 | 竞价上限 5，缺 5 槽，申请 3 台 |
| 常驻 2 槽已满，另有 3 份待领 | 竞价上限 3，申请 2 台。下一轮确认 4 槽在途后不重复购买 |
| 常驻 2 槽空闲，2 份待领，无竞价，随后常驻失联 | 初始不采购。撤权确认后缺 2 槽，申请 1 台。若撤权前已有领取进展，重算后再决定 |
| 常驻 2 槽，常驻执行 2 份，竞价执行 1 份，无待领 | 允许试排。确认停领前收尾量为 0，确认后新样本收尾量为 1，竞价上限降至 0，无需补机 |
| 等待回收期间反弹 2 槽，另有一台可恢复的空闲竞价 | 先恢复，确认期间不为同一缺口再买 |
| 样本过期、点名收尾占用未知、在途规格未知 | 分别测试。冻结依赖缺失事实的动作。未知规格仍占台数，不抵扣路由缺口 |

## 二、两端运行

- [x] **04　处理器与执行。** 在 [`task`](../task/definition.go)、[`worker`](../worker/handler.go) 和 `worker/internal/execution` 补齐类型绑定、默认编解码与执行入口。先用仅实现 `Claim`、`Commit` 的测试任务源完成一份任务，再测试续期、取消、失权、归还和结果查证。领取回包丢失后沿用原会话与请求号，撤权后仅查证。未知决定保留本地占位。
- [x] **05　注册与控制。** 在 `protocol`、`engine/internal/session` 和 `worker/internal/lifecycle` 接通宿主核验的身份、启动标识、自检、心跳、指令和退出。模拟乱序心跳、重启、旧许可到期、关闭预取及抢占。`ClaimsStopped` 只确认停领，已有工作继续续期和提交。有待查证请求、外部占用或未结束的调用时不得报告 `Drained`。
- [x] **06　本地跑通一轮。** 在 [`engine`](../engine/engine.go) 装配启动、登记、采样、授权、试算、指令和管理入口。`internal/testkit` 按需提供可控时间、内存状态与模拟云。`examples/minimal` 展示一份任务声明和一个处理器，`integration` 验证从纯常驻到混合池复用同一处理器。`Preview` 与调度共用规划器，断言没有维护、授权写入、指令或云写入。

从接入方视角再验收两项。

1. 不提供任何 [`Module` 钩子](../worker/module.go)也能执行。启用钩子后，验证准备失败仍清理、自检失败不领任务、恢复前复检、采集不泄露原始参数。处理器无需持有执行令牌、管理心跳或决定重试位置。
2. 并发启动 `Run` 和首次 `ApplyPool`，分别覆盖就绪、初始化失败和取消。更新失败保留旧值。旧依赖在 `Retirement.Done` 关闭或对应 Worker 的 `Run` 返回后才能释放。配置和凭据由宿主注入，仅驻留内存，检查日志、心跳和持久记录没有原始参数。

### 本地验收记录

- [最小示例](../examples/minimal/main.go)使用 `engine.New`、`worker.New` 与 `worker.Bind` 运行整数平方处理器。输入 7，输出 49。[最小任务源测试](../worker/runtime_test.go)单独覆盖只实现 `Claim`、`Commit` 的任务源。
- [集成测试](../integration/runtime_test.go)先用常驻执行输入 7，停掉旧进程后以同一处理器接入严格混合池。常驻执行输入 2 时保持忙碌，竞价执行输入 3 并返回 9。随后常驻返回 4，模拟云共创建和释放各一台。另测暂停领取、恢复前自检和配置更新失败。
- [执行测试](../worker/internal/execution/executor_test.go)核对原请求查证、续期令牌轮换、失权、取消、预取关闭和待确认占位。[控制端测试](../engine/runtime_test.go)核对首次登记等待、旧启动身份、乱序心跳和依赖退役。时间推进用标准库 `testing/synctest`。
- 本地引擎按序处理控制调用和池调度，宿主依赖须遵守调用超时。第二阶段的内存队列只验证进程内行为。跨范围切换、事务与接管的实测见第三阶段。

## 三、一致性与恢复

使用独立测试库和真实并发连接。`pgstate`、`pgqueue` 分开交付迁移，分别验证空库安装与升级。根模块不导入适配器，数据库集成用例放在 `postgres/integration`。

- [x] **07　调度状态与接管。** 按 [`state.Store`](../state/store.go) 实现 `postgres/pgstate`。用两个控制副本验证租约、代次和修订号，旧持有者无法提交。创建占位和操作一起登记，节点终结和恢复通知一起提交。`engine/internal/reconcile` 覆盖创建回包丢失、重启和不完整观测。缺少原请求时只查证，不能用新模板重建旧请求。
- [x] **08　共用领取事务。** 在 [`pgqueue/internal/txqueue`](../postgres/pgqueue/internal/txqueue/transaction.go) 先实现授权安装与查证，再实现读取并保护完整读集、调用 02、复核时效、记录预留与执行权、提交和恢复。只对确定的事务冲突做有限重试。业务处理器始终在事务外运行。用两连接争最后一份任务和最后一个额度，同一请求重放只能得到原决定。
- [x] **09　标准队列。** 按[生产、调度和执行三个入口](../postgres/pgqueue/roles.go) 接入 08。先跑通提交、采样、领取、提交结果和查询，再补 `SubmitTx` 回滚、去重冲突、`Wait` 取消等待、显式取消和零 Worker 维护。业务方只绑定任务定义和处理器，队列回调为零。
- [x] **10　已有业务表。** 保留原生产入口。用 [`List`、`Load`、`Finish`](../postgres/pgqueue/table.go) 和 [`tableworker`](../postgres/pgqueue/tableworker/binding.go) 复用 08。单路由只投影 `task_id`、`version` 即可测试。SDK 负责有序分页、时间筛选、辅助表过滤和事务。验证坏行不挡后续任务、行变化后重读、旧结果不能覆盖新版本。无人在线时控制端复用 `Finish` 终结未执行的过期行，`AttemptID` 为空。
- [x] **11　组合验证。** 在 `task/tasktest` 复用两种入口共同遵守的断言。由 `postgres/integration` 运行下方场景，另测控制端切换、执行权过期、队列切换和缩至零后再次唤醒。`ApplyPool` 拒绝跨队列替换，`SwitchQueue` 核实旧范围处置和新范围归属。移除处理版本前核对存量工作与允许继续提交的版本。

两条路径都由控制端按 [`PoolConfig.Retry`](../engine/pool.go) 发布授权，首次成功领取时固定重试安排。单独验证默认 3 次机会、两次间隔分别为 1 秒和 2 秒。换机、失租恢复和回包丢失不消耗业务失败预算。改变池策略不改写已领取任务的安排。

额外检查两个容易遗漏的边界。表映射的 `BoundSource` 已携带处理器，重复传入 `Handlers` 应在注册前失败。零 Worker 时，常驻服务仍定期调用 [`Maintain`](../task/recovery.go) 恢复失租和处理过期任务，只读采样不得顺带写库。

### 两种 PostgreSQL 入口共用的验收场景

分别重置数据后运行[同一组事件](./postgres-task-lifecycle-review.md)。常驻 2 槽，竞价甲乙各 2 槽，禁用预取，采用阶段一的单路由条件。用测试专用退避安排控制 T4 的可领时点，核对数据库、处理器调用记录和模拟云操作。

| 事件 | 必须观察到的结果 |
| --- | --- |
| 提交 T1–T5，常驻先领 T1、T2 | 创建甲乙，部署中不重复购机。甲领 T3、T4，乙领 T5 |
| T1、T3 完成，T4 首次失败进入退避，追加 T6 | 即使竞价先请求，T6 也留给常驻。甲乙停领，乙继续处理 T5 |
| T2、T6 完成，T5 结果已提交但回包丢失 | 队列在途为零，乙本地仍有待查证操作，不能提前回收 |
| 查明 T5，T4 到期并由常驻完成 | 6 份逻辑任务成功，处理器共调用 7 次，只有 T4 执行两次。两台竞价满足等待条件后回收，常驻保持在线 |

### 第三阶段验证记录

本地运行 PostgreSQL 16.15，各用例使用独立 schema，控制状态与任务源分别从空库和首版迁移验证。两套任务源都使用真实 SQL 事务。云端由 `internal/testkit` 模拟。

| 验证项 | 实测结果 |
| --- | --- |
| [混合与零常驻](../postgres/integration/lifecycle_test.go) | 两条路径各完成 6 份任务、调用处理器 7 次，T4 重试一次。T5 已提交但本地仍待查证时未回收，最终各创建和释放 2 台。另测零常驻连续两次由零唤醒 |
| [并发与恢复](../postgres/integration/transaction_test.go) | 两连接争最后一份任务、最后一个额度各只有一个成功。验证续期重放、失租收回、通知去重、显式归还、撤销和行版本变化 |
| [提交边界与重试](../postgres/integration/fault_test.go) | 延迟约束触发器让 COMMIT 失败，独立连接确认原执行仍在、结果未生效。重提只写一次。实测默认 1 秒、2 秒间隔与第三次终结，修改池策略只影响新任务 |
| [持久控制与迁移](../postgres/integration/control_test.go) | 验证代次与修订号、控制端重启后的创建查证、跨范围切换和移除旧版本前的存量核验 |
| [授权与接管后的通知](../postgres/integration/restart_test.go) | 授权已安装但回执丢失时重新核实，任务只执行一次。恢复调用失败先保留未送达记录，换副本后继续投递。只收回指定会话，原执行不再能写入 |

用例区分事务提交失败、业务写回异常、成功提交后的回包丢失和控制端重启。回包丢失由测试在数据库实际提交后截断返回值。未进行数据库主从切换、物理断电或付费云测试。

## 四、腾讯云部署

- [x] **12　离线验证部署与平台映射。** [混合池示例](../examples/mixed/main.go)检查常驻优先、积压扩容和空闲回收。[制品校验](../deploy/validate_test.go)、[元数据](../provider/tencent/guest/metadata_test.go)、[CVM 适配器](../provider/tencent/cvm/adapter_test.go)和[官方 SDK 传输测试](../provider/tencent/cvm/sdk_test.go)覆盖请求、响应、凭据隔离、归属和释放证据。
- [ ] **13　单台真实联调。** [实机用例](../provider/tencent/cvm/integration/live_test.go)、[镜像安装任务](../provider/tencent/cvm/integration/installer/main.go)、[业务 Worker](../provider/tencent/cvm/integration/worker/main.go)及[执行说明](../provider/tencent/cvm/integration/README.md)已准备。仍需在授权的隔离测试环境验证真实创建、开机、私网取件、注册执行、主动退还和资源清零。真实抢占单独留证。

| 本地验证 | 已核实的行为 |
| --- | --- |
| [零常驻单台联调](../provider/tencent/cvm/integration/lifecycle_test.go) | 一份输入触发一次模拟创建。拒绝坏签名和损坏制品，再安装正确版本。子进程使用双向 TLS 报告启动、注册、自检并获取许可，提交唯一结果 49。停领和排空后只发起一次退还，平台仍在退还时保留占位，模拟确认释放后归零 |
| [部署失败与抢占](../integration/deployment_test.go) | 非授权进度和错误版本被拒绝。失败、超时分别回收并触发连续失败保护。抢占中断后任务归还，常驻 Worker 完成同一任务，控制端未主动销毁常驻机器 |
| [心跳阻塞](../worker/interruption_test.go) | 启动时已有抢占信号则不接单。运行时独立轮询，心跳仍阻塞时就取消执行并归还任务，迟到许可无法恢复领取 |
| [失去创建回包后的清查](../provider/tencent/cvm/integration/lifecycle_test.go) | 仅凭本次创建操作找回唯一受管实例，核实完整归属后退还并检查释放。缺页或单次查无实例不能推定释放 |

单台用例使用测试宿主的内存队列和状态库。腾讯云 API、元数据和挂载目录在本地模拟，未观察到平台真实抢占或退还终态。

## 五、业务接入优化

| 步骤 | 已实现的范围 | 验证入口 |
| --- | --- | --- |
| 14 | 可挂载的 HTTPS 控制通道，接管前停止新领取，保留管理指令及在途执行，换代注册 | [接管](../integration/takeover_test.go)、[身份与请求边界](../controlhttp/http_test.go) |
| 15 | 池内串行、跨池独立。失联宽限、队列占用核对、按寿命及部署版本排空 | [维护回收](../integration/retire_test.go)、[跨池隔离](../postgres/integration/isolation_test.go) |
| 16 | 已有表的执行进度、撤销、状态与历史查询、同库事务重跑和旧轮次保护 | [执行管理](../postgres/integration/manager_test.go) |
| 17 | 签名清单和制品校验，程序与清单一起安装，重复安装复核 | [安装器](../deploy/install_test.go)、[腾讯云离线子进程](../provider/tencent/cvm/integration/lifecycle_test.go) |
| 18 | 本机资源不足归还、健康复查、按公开错误码冻结退避计划、加权需求 | [资源恢复](../integration/retire_test.go)、[候选与重试](../postgres/integration/manager_test.go)、[容量](../engine/internal/planner/capacity_test.go) |
| 19 | 空领退避、按会话查询、未领取决定按批清理、候选按页汇总和路由分段 | [迁移 004](../postgres/pgqueue/migrations/004_history.sql)、[采样基准](../postgres/integration/sample_bench_test.go) |
| 20 | 单类型用 `OpenMappedScheduler` 与 `OpenSingle`。不使用截止时间时可省略控制端终结绑定 | [装配](../postgres/integration/fixture_test.go)、[无截止时间](../postgres/integration/manager_test.go) |
| 21 | 通用大批量导出，覆盖中断、同编号重跑、自动续期、进度、两份产物及一次最终写回 | [处理器](../examples/artifacts/export.go)、[全流程](../postgres/integration/artifacts_test.go) |

### 采样基准

Windows、Go 1.26.5、临时 PostgreSQL 16.15。用已有表入口查询 `task_id` 和 `version`，每个规模测 5 次。基线为本轮引入按页汇总前的实现，数据为 Go 基准的每次操作分配量，包含事务、读取和汇总，不含迁移和造数。

| 候选条数 | 优化前 B/op | 优化后 B/op |
| --- | --- | --- |
| 0 | 18,641 | 20,214 |
| 1,000 | 2,500,968 | 171,024 |
| 10,000 | 32,700,440 | 1,363,323 |

空表路径略增，万行采样分配量减少约 96%。实际领取仍要解析有序候选，同池写入仍按控制行串行。此处没有测量生产吞吐或进程峰值内存。

## 六、可靠性和业务接入

| 步骤 | 交付 | 复核入口 |
|---|---|---|
| 22 | 失租后重新竞争、恢复快照和会话 | [真实数据库易主](../postgres/integration/reacquire_test.go) |
| 23 | 实例回收查证、退避、告警和人工恢复 | [归属与回执测试](../integration/recovery_test.go) |
| 24 | 已有表批量运行状态和在途分页 | [管理接口](../postgres/pgqueue/manager.go) |
| 25 | 独立依赖声明与外部应用编译 | [独立模块检查](../integration/modules_test.go) |
| 26 | 首次接管、重新调度、等待取消和固定重试间隔 | [管理事务测试](../postgres/integration/operations_test.go) |
| 27 | 常驻复查、人工暂停保护、指令和排空超时 | [命令测试](../engine/commands_test.go) |
| 28 | 一次性节点引导和非阻塞观测 | [节点启动](../deploy/bootstrap.go)、[运行事件](../engine/events.go) |
| 29 | 双端接入与一万行并发领取、续租、提交验证 | [接入示例](embedded-integration.md)、[积压测试](../postgres/integration/backlog_test.go) |

## 七、嵌入装配与运行管理

| 步骤 | 交付 | 复核入口 |
|---|---|---|
| 30 | 同步启动、失败清理与两种 PostgreSQL 装配 | [控制端](../postgres/pghost/start.go) |
| 31 | 可关联并在分页前过滤的只读状态 | [视图联调](../postgres/integration/runtime_view_test.go) |
| 32 | 独立授权的管理 HTTP 通道 | [管理测试](../managementhttp/http_test.go) |
| 33 | 池级停领、恢复及指定节点排空回收 | [重启恢复](../postgres/integration/host_test.go)、[回收](../integration/retire_test.go) |
| 34 | 获取部署标识，复核已安装制品并注册 | [离线子进程](../provider/tencent/cvm/integration/lifecycle_test.go) |
| 35 | 本地预检、暂停启动和试算 | [启动试算](../integration/pause_test.go) |
| 36 | 执行次数、阶段进度和工作卷保护 | [磁盘保护](../worker/space_test.go) |
| 37 | 显式重试预算与双端依赖隔离 | [命令测试](../engine/commands_test.go)、[双端示例](embedded-integration.md) |

## 八、生产接入与外部项目验证

| 步骤 | 交付 | 复核入口 |
| --- | --- | --- |
| 38 | 等待云端归属和平台状态，有界重试且复用启动标识 | [注册重试](../worker/registration_test.go)、[延迟库存](../integration/registration_test.go) |
| 39 | 整池维护开关、停领禁购、恢复自检和暂停容量解释 | [混合池试算](../integration/pause_test.go)、[管理通道](../postgres/integration/host_test.go) |
| 40 | 在 Finish 事务中直接提供执行者、次数和时间 | [执行事实](../postgres/integration/restart_budget_test.go) |
| 41 | 非活动任务人工重开，重置预算并隔离历史决定 | [任务管理](../postgres/pgqueue/manager.go)、[旧请求重放](../postgres/integration/restart_budget_test.go) |
| 42 | 流式计算摘要、签署并上传制品 | [发布校验](../deploy/publish_test.go)、[离线子进程](../provider/tencent/cvm/integration/lifecycle_test.go) |
| 43 | 单类型 Worker 一次传入执行选项 | [装配示例](../postgres/examples/embedded/worker.go)、[真实文件产物](../postgres/integration/embedded_test.go) |
| 44 | 有界指标快照、结束节点分页与可选保留期限 | [历史查询](../postgres/integration/node_history_test.go)、[清理保护](../state/history_test.go) |
| 45 | 三个模块独立打包及五种外部消费组合 | [模块验证](../integration/modules_test.go)、[发布规则](./project-layout.md#发布规则) |

## 九、事务、性能和常驻维护

| 步骤 | 交付 | 复核入口 |
|---|---|---|
| 46 | 为 Finish 设置保存点，隔离未接受的领域写入 | [多表、无效输入、超时终结](../postgres/integration/atomic_finish_test.go) |
| 47 | 常驻身份维护覆盖离线、重启和在途执行 | [注册、撤权、重启及 HTTPS 管理](../postgres/integration/host_test.go) |
| 48 | 已有表单路由按数据库聚合并按裁决偏移取行 | [稀疏联表](../postgres/integration/scale_test.go)、[常驻预留](../postgres/integration/selection_test.go)、[并发领取和续租](../postgres/integration/backlog_test.go) |
| 49 | 非阻塞事件区分业务返回和确认提交 | [丢失提交回执](../postgres/integration/lifecycle_test.go)、[事件及隐私](../worker/events_test.go) |
| 50 | 迁移 006 与 Inspect、Running 统一执行权有效期 | [运行状态](../postgres/integration/atomic_finish_test.go) |
| 51 | 未登记首轮可重开，冲突携带轮次和原因 | [回滚及并发重开](../postgres/integration/restart_budget_test.go) |
| 52 | 工作目录可选创建、读写检查和清理异常报告 | [目录探测](../worker/events_test.go)、[磁盘保护](../worker/space_test.go) |
| 53 | 快照合并与历史保护规则开放给外部存储 | [快照单测](../state/history_test.go)、[持久化恢复](../postgres/integration/node_history_test.go) |

### 步骤 46–53 本地验证记录

Windows amd64、Go 1.26.5、独立 Docker PostgreSQL 16.15。三个模块共通过 159 个顶层测试，其中 44 个为 PostgreSQL 集成测试。Linux 容器使用同一数据库独立运行全量 `-race`，另外执行了 `go vet` 和五种外部模块组合测试。真实腾讯云 `TestLiveSingleSpot` 未运行。

[已有表联表负载](../postgres/integration/scale_test.go)以业务表与依赖表按 ID 关联，初始就绪比例 1%，按优先级降序。每个规模执行 6 轮采样、领取和提交，每轮确认剩余就绪数量、权重、选中 ID 及提交决定。计时包括客户端与数据库之间的真实事务，排除造数。基线使用本轮改动前的工作区和同一测试，表内为单次运行的中位数。

| 候选行 | 操作 | 优化前 | 优化后 |
|---:|---|---:|---:|
| 10,000 | 采样 | 41.84 ms | 11.26 ms |
| 10,000 | 领取 | 48.26 ms | 38.05 ms |
| 100,000 | 采样 | 420.29 ms | 70.40 ms |
| 100,000 | 领取 | 471.69 ms | 212.44 ms |

[并发用例](../postgres/integration/backlog_test.go)在独立的全就绪表上启动 4 个 Worker，各领取、续租、提交一次。10 万行中产生 4 个不同的执行和 4 次业务写入，三阶段最大延迟分别为 582.31、10.94 和 19.64 ms。另用单表示例 `BenchmarkMappedSample` 每组测量 5 次，1 万与 10 万行分别为 17,609 和 17,648 B/op，均为 218 allocs/op。分配量仅指 Go 进程。

这些数字用于对比相同环境下的改动，不代表持续吞吐或生产时延承诺。单路由仍需数据库全量校验候选，领取可能再次查询原表，同池写入仍串行。多路由继续走有序游标路径。

## 十、生产接入与持续负载

| 步骤 | 交付 | 复核入口 |
|---|---|---|
| 54 | 单路由已有表共用 SingleTable，无截止时间的控制端只需 List 和任务声明 | [双端映射](../postgres/examples/embedded/mapping/queue.go)、[截止时间检查](../postgres/integration/shutdown_test.go) |
| 55 | 两类队列统一支持 Prepare、Validate、Start 和 Apply，复用已绑定的调度端 | [装配入口](../postgres/pghost/start.go)、[装配校验](../postgres/pghost/start_test.go)、[运行中更新](../postgres/integration/shutdown_test.go) |
| 56 | 派生上下文继承执行信息，区分临时无法上报进度和执行取消 | [ExecutionFrom 和 TryReport](../worker/handler.go)、[续租时上报](../worker/internal/execution/idle_test.go) |
| 57 | Worker 主动停领、续租排空、查证、超时归还，支持凭据到期前排空 | [停机时序](../worker/shutdown_test.go)、[两种任务源](../postgres/integration/shutdown_test.go) |
| 58 | 五种管理操作统一托管事务并核对业务写入行数，提交不明时交给宿主查证 | [事务入口](../postgres/pgqueue/change.go)、[并发冲突与回滚](../postgres/integration/change_test.go)、[丢失回执](../postgres/integration/receipt_test.go) |
| 59 | 执行历史保留原因码、失败次数、退避时间和耗时，兼容既有记录 | [历史查询](../postgres/pgqueue/manager.go)、[失败后成功](../postgres/integration/change_test.go) |
| 60 | 同池写入在快照前排队，避免大量新领取堵住续租和提交，空领自适应退避 | [队列争用](../postgres/pgqueue/internal/txqueue/gate_test.go)、[持续压测](../postgres/integration/sustained_test.go)、[实测与限制](./sustained-load.md) |
| 61 | 完善嵌入式示例、制品发布和迁移指引，独立验证 GORM 宿主 | [生产接入与切换](./embedded-integration.md#生产接入与切换)、[版本变更与文件发布](../postgres/integration/publication_test.go)、[外部事务示例](../integration/testdata/gorm/transaction_test.go) |

### 步骤 54–61 本地验证记录

Windows amd64、Go 1.26.5、独立 Docker PostgreSQL 16.15。三个模块的常规回归通过 178 个顶层测试，跳过需要真实腾讯云环境的 `TestLiveSingleSpot`。Linux 容器对三个模块执行全量 `-race` 通过。另通过 `go vet`、外部模块组合与独立 GORM 宿主测试。自定义实现或模拟 `worker.Worker` 的接入方需补齐 `Shutdown(context.Context) error`。停机时须等 Run 返回后再关闭数据库。

10 万行、10 会话、全部就绪的 5 分钟负载使用默认事务时限，完成 2935 次提交。100 和 500 会话测试放宽了时限，领取 P99 超过默认 5 秒。详见[持续负载记录](./sustained-load.md)中的对账口径、百万行数据和复现步骤。

## 十一、持续并发与接入收尾

| 步骤 | 已实现内容 | 复核入口 |
|---|---|---|
| 62 | 独立进程和连接池，完整 Worker 经 HTTPS 注册、领取、报告进度、续期、提交和排空 | [进程负载](../postgres/integration/process_load_test.go)、[实测及限制](sustained-load.md) |
| 63 | 同库同队列的撤销监听批量查询，空闲降频，领取唤醒，进度可选合并 | [监听](../postgres/pgqueue/watch.go)、[进度](../worker/internal/execution/progress.go) |
| 64 | 授权与领取独占池，执行按任务加锁，不重写池版本。授权内容按队列和版本复用，始终重读占用 | [事务入口](../postgres/pgqueue/internal/txqueue/db.go)、[跨连接池并发](../postgres/integration/concurrency_test.go) |
| 65 | 唯一单路由的有界领取，保留常驻匹配和顺序，全量校验仍为默认 | [候选筛选](../postgres/pgqueue/single.go)、[严格和有界对照](../postgres/integration/selection_test.go) |
| 66 | 已确认的失效许可写入未生效决定，查证封住迟到请求，分批清理过期空领 | [原请求查证](../postgres/pgqueue/claim.go)、[保留期](../postgres/integration/manager_test.go) |
| 67 | 托管操作按请求号查证和幂等重放，兼容 ORM 影响行数 | [回执与故障注入](../postgres/integration/receipt_test.go)、[GORM](../integration/testdata/gorm/transaction_test.go) |
| 68 | 宿主取消触发限时优雅停机，临近租约到期先续期再提交，慢写跨期回滚 | [优雅停机](../worker/shutdown_test.go)、[提交边界](../postgres/integration/concurrency_test.go) |
| 69 | 上线预检、按 Worker 查询、运行视图、嵌入式示例和 Linux 镜像启动验证 | [预检](../postgres/pgqueue/preflight.go)、[管理](../postgres/pgqueue/manager.go)、[镜像入口](../examples/bootstrap/launch_linux_test.go) |

### 步骤 62–69 本地验证记录

Windows amd64 全量通过 201 个顶层测试。Linux amd64 的三个模块全量 `-race` 通过 202 个顶层测试，含 Linux 镜像入口的真实子进程替换。两轮均连接真实 PostgreSQL 16.15，均仅跳过付费的 `TestLiveSingleSpot`。独立 GORM 宿主、模块组合、`go vet` 与格式检查通过。

在同一台机器、相同数据和索引上，10 万行、10 个竞价会话使用全量校验与有界领取分别达到 23.07 和 96.48 次提交/秒。双池 100 会话通过默认事务时限。双池 500 会话各自连续发压 5 分钟，独立复测在默认 5 秒和显式 10 秒事务时限下分别完成 45,972 和 44,893 次领取、续租与提交，逐条对账通过。完整的 3 进程、12 Worker 在 120 秒发压后逐条核对了 8,559 次提交。**同规格 5 秒时限的早期测试曾出现 186 次调用错误**，不同机器负载下的失败轮次和复现条件见[持续负载](./sustained-load.md)。

## 步骤 70–77 控制端和持续并发

| 步骤 | 改动和验收条件 | 入口 |
|---|---|---|
| 70 | 分别量取本地排队、取连接和开事务、绑定授权、筛选、裁决、业务加载、写入、提交。按 30 秒窗口检查整池持续推进，逐条对账 | [会话压测](../postgres/integration/sustained_test.go)、[进程压测](../postgres/integration/process_load_test.go) |
| 71 | 慢采样、维护、授权和云调用等待期间响应稳定心跳。抢占、容量变化、命令变化仍串行核对 | [池循环](../engine/traffic.go)、[阻塞测试](../engine/runtime_test.go) |
| 72 | 常驻注册和离开合并提交，失败不发布。常驻池免采购采样，混合池从同一需求快照复用占用，销毁前复核 | [调度](../engine/schedule.go) |
| 73 | 按 Worker 索引比较相邻授权。独立会话只解码已验证的单份授权，始终读取实时占用和数据库时钟 | [复核](../task/review.go)、[投影](../postgres/pgqueue/internal/txqueue/lanes.go) |
| 74 | 合并任务、尝试和请求写入。单路由复核按新旧授权分别计算行数上界，全量聚合限制并行内存 | [存储](../postgres/pgqueue/internal/txqueue/storage.go)、[查询](../postgres/pgqueue/single.go) |
| 75 | 显式启用独立额度并行、单行业务提交。本阶段共享配额和混合池保留整池裁决，步骤 78–79 扩展了并行路径。默认业务写回继续使用可串行化事务 | [并发测试](../postgres/integration/lanes_test.go)、[混合池](../postgres/integration/concurrency_test.go) |
| 76 | 已有表 Worker 继承表路由，腾讯云候选和模板一起声明，模块组合独立构建 | [业务示例](../postgres/examples/embedded/worker.go)、[云绑定](../provider/tencent/cvm/binding.go) |
| 77 | 提供重试降级建议、管理提交回执自动查证、存量批量接管。验证冲突、回滚和同号重放 | [管理回执与接管](../postgres/integration/receipt_test.go) |

Linux amd64 在 PostgreSQL 16.15 上执行三个模块的普通测试和竞态检测，各通过 216 个顶层测试。两轮都只跳过付费腾讯云用例 `TestLiveSingleSpot`。独立模块构建、GORM 宿主、`go vet` 和格式检查通过。100 万行、10 分钟的 500 个完整 Worker 复测完成 239,342 笔，双连接池 500 个竞价会话完成 196,019 笔。双池领取 P99 为 2.44 秒，仍超过 2 秒目标。两个最终场景各测一次，尚未验证三次独立重复的稳定上限。

压测条件、失败轮次和指标口径见[持续并发验证](./sustained-load.md)。数据库升级与可选并行路径的约束见[任务源](./task-sources.md)。

## 动态调度与恢复（步骤 78–85）

| 步骤 | 交付 | 验收 |
|---|---|---|
| 78 | 复核单路由池、路由、会话和历史占用后拆分动态授权 | 自动扩容的竞价池可并行领取，超额或缺失授权回退 |
| 79 | 混合池保护常驻队首，合并常驻领取进展 | 队首归常驻，积压减少时核准空闲量，撤权删除投影 |
| 80 | 多进程真实 PostgreSQL 动态压测 | 模拟云返回实例，真实控制器采样并发放许可，每 30 秒检查持续进展 |
| 81 | 控制器替换、重连与抢占 | 新代次实际写回，抢占归还和平台释放证据分别核验 |
| 82 | 收敛授权版本变化，合并注册和首次就绪，分离旧会话查证 | 旧请求不能越权，冲突重试不重复写入 |
| 83 | 连接池统计和有界历史清理 | 迁移 009，过期结果清理后仍可确认提交和去重 |
| 84 | 监控采购、资源占位和恢复积压 | Inspect 与采购限制使用同一小时窗口，未知结果保留占位 |
| 85 | 单路由配置、运维和升级说明 | 使用相同映射装配两端，单行提交另行确认 |

Linux amd64 与真实 PostgreSQL 16.15 上，三个模块普通和竞态测试各通过 227 个顶层用例，均只跳过付费云联调。独立模块组合、GORM 宿主和 go vet 通过。100 万行、5 进程、每组 5 分钟，在中点阻断控制器续租。500 竞价和 10 常驻加 490 竞价分别提交 133,750 和 182,360 笔，领取 P99 分别为 1.147 秒和 944 毫秒。控制租约自然到期后，两组均有 500 个新代次提交者，任务失租和重复写回均为零。运行期仍有领取超时、旧授权拒绝及冲突重试。

见[持续并发验证](./sustained-load.md)、[任务源边界](./task-sources.md)和[接入指南](./embedded-integration.md)。批量抢占在小池中单独验证，云库存和抢占通知由测试程序模拟。

## 每批如何验收

在仓库根目录执行。数据库用例需要将 `YOMI_SPOT_TEST_DSN` 设置为指向独立测试库的连接串，账号需能创建和删除自己的 schema、表、函数和触发器。未设置时数据库用例跳过，不能据此认定第三阶段通过。

```sh
go test -count=1 ./internal/matching ./task ./engine/internal/planner ./engine
go test -count=1 ./engine/... ./protocol ./task ./worker/... ./integration
go run ./examples/minimal
go run ./examples/mixed
go test -count=1 -v ./deploy ./provider/tencent/guest ./provider/tencent/cvm/...
go test -count=1 -v ./postgres/integration
go test -count=1 -v -run 'TestSparseBacklog|TestLargeBacklogConcurrentClaims|TestSingleRoute' ./postgres/integration
go test -count=1 -v -run 'TestShutdown|TestForcedShutdown|TestManaged|TestManagementUnknown|TestAttemptHistory|TestArtifactPublication|TestSustainedClaims' ./postgres/integration
go test -count=1 -v -run 'TestWorkerProcessLoad|TestMixedPriorityAcrossPools|TestIndependentAttempts|TestSlowFinish|TestReceipt|TestPreflight|TestIdleWatch|TestClaimRefresh' ./postgres/integration
go test -count=1 -tags='gormcheck modulecheck' ./integration
go test -run '^$' -bench BenchmarkMappedSample -benchmem -benchtime=5x ./postgres/integration
go test -count=1 ./... ./postgres/... ./provider/tencent/cvm/...
go vet ./... ./postgres/... ./provider/tencent/cvm/...
```

并发用例在支持的环境追加 `-race`。记录实际执行的用例、跳过项及原因，区分离线测试、真实 PostgreSQL 和付费云联调。`[no test files]` 只说明包可编译。发布前按[模块发布规则](./project-layout.md#发布规则)验证关闭工作区后的独立构建和组合接入。
