# 用已有 PostgreSQL 表接入报表导出

[完整联调用例](../postgres/integration/embedded_test.go)从插入一条报表请求开始，最后打开成功提交所引用的文件。控制端与 Worker 使用两个数据库连接池，通过 HTTPS 传递控制消息。测试在同一进程里运行两端，腾讯云离线测试另行覆盖独立进程。

## 最少要实现什么

| 代码 | 业务方提供的内容 |
|---|---|
| [共享契约](../examples/artifacts/contract/export.go)和[业务处理器](../examples/artifacts/export.go) | 输入行数、输出目录、生成文件的逻辑。处理器响应取消并报告进度 |
| [共享表映射](../postgres/examples/embedded/mapping/queue.go) | List 给出候选，Load 在短事务内核对版本，Finish 条件写回被接受的产物引用 |
| [常驻服务](../postgres/examples/embedded/host/host.go) | 注入控制库、任务库、认证后的身份、资源池和可选云适配器。挂载控制路由并负责启停 |
| [Worker 程序](../postgres/examples/embedded/worker.go) | 注入本机配置、任务库、认证客户端、工作目录和输出目录。常驻与竞价只需分别提供登记身份或实例身份与构建信息 |

### 启动入口

| 应用场景 | 交给 SDK 的内容 | 入口 |
|---|---|---|
| 内置 PostgreSQL 队列 | 控制器配置、连接、池路由和容量策略 | `pghost.Start(ctx, cfg)` |
| 已有 PostgreSQL 业务表 | 表映射提供路由与任务类型，池只补容量策略 | `pghost.StartMapped(ctx, cfg, table, mapping)` |
| 自有任务源 | 宿主已经装好的 Store、Scheduler 和 Provider | `engine.Start(ctx, config, deps, pool, bindings)` |

[PostgreSQL 入口](../postgres/pghost/start.go)在没有单独指定 State.DB 时借用 Queue.DB。内置队列可省略 Scope，已有表继承 Table.Routing。两种方式都校验数据库实际范围。启动返回时首池已经挂载，失败时已等待引擎退出。宿主取消上下文后调用 `Wait`，或直接调用 `Close` 等待结束，再关闭连接池。后续资源池可使用同一 Controller 的 `ApplyPool`。宿主注入 `Events` 时应使用缓冲通道。

### 从生产到完成

1. 发布阶段显式执行 `pgstate.Migrate` 和 `pgqueue.Migrate`。给两端注入指向同一队列范围的连接池。Worker 需要直接访问任务库和被映射的业务表，控制通道只负责注册、心跳和命令。
2. 宿主调用 `host.Start`，用现有 HTTPS 服务挂载处理器。常驻 Worker 的 Principal 必须来自经核实的身份。示例测试使用回环服务和测试身份，生产环境应由认证中间件核验凭据并绑定实例。
3. 生产事务插入业务行，给出稳定输入版本、就绪时间和优先级。变更输入须有新的业务版本。已有终态的成功任务如要重新计算应使用新的逻辑任务 ID。
4. Worker 用 `RunWorker` 组装运行时。单类型通过 `tableworker.OpenSingle` 传入映射和业务处理器，按需追加 `tableworker.Options` 设置 `Timeout`、`Classify` 和 `NeedsWorkDir`。SDK 负责许可、领取、执行权维护、提交和回收工作目录。无需在 Load 内自行改写运行中状态。失租归还不会调用 Finish 来重置业务行。
5. 处理器将文件写到独立目录。Finish 使用借入的同一短事务写入引用。数据库事务可能重试，不在回调中执行上传、删除或发送通知。只将获准提交的目录提供给下游，未引用目录按业务策略清理。
6. 后台仅展示当前页时用 `InspectMany` 补充进度。需要按运行条件筛选、统计或排序时，先关联 `task_runtime`。管理事务与历史接管见[任务源指南](task-sources.md)。

### 启用前检查和管理

1. `engine.ValidatePool` 复用资源池的本地校验，不取得控制租约。腾讯云适配器检查池标签和部署标识。账号权限、库存和实际购机需另外验证。首次装配也会执行这些检查。
2. 首次挂载时设置 `StartPaused=true` 可同时停止自动伸缩与新领取。调用 `Preview` 查看当前队列样本和容量缺口。零在线成员可以试算冷启动。若在线成员正在停领或恢复自检，`awaiting_worker_checks` 会阻止按缺失的槽位给出采购建议。`PausedResidentSlots` 和 `PausedSpotSlots` 展示已确认暂停的槽位。已有节点仍会对账，已登记的云操作、抢占、启动超时和显式回收仍可能推进。对已有资源做完全离线检查时只用本地校验。
3. 宿主认证后分别挂载 `controlhttp.Handler(controller, identity)` 和可选的 `managementhttp.Handler(controller, authorize)`。管理回调按请求身份、操作和目标池授权。省略回调拒绝所有请求。前缀可用 `http.StripPrefix`，客户端将同一前缀包含在 HTTPS 地址内。远程管理端使用 `managementhttp.NewClient`，可直接作为 `engine.Management`。宿主负责 TLS、权限、审计和路由到当前控制副本。
4. 日常维护用 `SetMaintenance(ctx, pool, true)` 一次写入两个开关，已有执行继续运行。若返回错误，先 `Inspect` 查证，重复暂停可重试队列撤权。原生无授权队列仍须等待停领确认。传 `false` 明确恢复两个开关，原暂停成员重新自检期间推迟采购，最长等待一个心跳超时。单机人工暂停仍然有效。首次启用需要分步确认时，用 `SetClaimsPaused(ctx, pool, false)` 恢复领取，核对常驻容量，再用 `SetScalingPaused(ctx, pool, false)` 开放伸缩。单独停领会阻止新采购，保留原伸缩开关值。
5. 临时控制当前会话用 `SetIntent`。常驻成员维护用 `SetResidentMaintenance(ctx, pool, residentID, true)`，授权操作名为 `resident-maintenance`。支持离线设置，重启后继续停领。查看 `WorkerView.Maintenance` 并等待停领确认和在途清空，再执行主机维护。解除时传 `false`，不解除整池暂停或独立会话命令。撤权回执不明时可重复提交同一意图。人工退还在线竞价节点时用 `Inspect` 取得同一条记录的 Owner 和 Instance，提交 `RequestRecycle` 后查看节点状态。请求成功表示已记录排空意图。SDK 等待同一指令的停领排空确认，核验各代占用与云端归属，直至确认释放。重复请求不会重复销毁。回收后仍有需求且允许伸缩时可能补购。

[管理联调](../postgres/integration/host_test.go)覆盖 HTTPS 路由、两种任务源、控制端和 Worker 重启。自定义管理实现需支持新增的 `SetResidentMaintenance`。自有状态存储可直接复用 [Snapshot.Apply](../state/change.go)，在同一次事务中先核对租约、队列范围、池和预期修订号，再合并变更、递增修订号并保存快照和事件。[历史清理规则](../state/history.go)随快照合并执行。单机维护按 ID 增量更新，池级暂停独立保存。配置和密钥仍由宿主注入。

### 常驻与竞价并用

常驻服务持续运行。仅使用常驻时，配置 `Residents`，省略 `Spot`。从零扩容时，保留 `Spot`、`Providers` 和调度端采样，允许常驻列表为空。两者同时启用时，SDK 按可用能力预留常驻空槽。两种 Worker 复用相同定义与业务回调。

[混合池用例](../postgres/integration/lifecycle_test.go)演示两个任务源、积压扩容、提交回执丢失、排空和回收。运行测试不会购买云实例。

### 节点如何自行启动

用 [deploy.Publish](../deploy/publish.go) 构建并上传制品。将成功返回的部署对象交给调度器，宿主负责私钥托管、上传权限和制品保留。

镜像提供宿主入口、受信公钥、业务依赖以及身份验证方式。只将公开的 DeploymentID 传给实例。宿主向 [deploy.Bootstrap](../deploy/bootstrap.go) 提供身份、安装目录、制品流获取函数和启动函数。可以将 `controlhttp.Client.ReportDeployment` 绑定到可选 Report。下载配置和认证信息由宿主掌握。

SDK 先读取标识对应的 JSON 清单和签名，核对签名、版本、路由、平台和架构，再按签名对象键读取可执行文件，校验长度与摘要后原子发布。相同目录再次引导时复核已安装程序，禁止替换成其他清单。Start 每次成功引导都会调用一次，应由宿主或服务管理器避免重复进程。Open 应支持上下文取消并设置下载超时。

Linux 镜像可参考 [启动入口](../examples/bootstrap/launch_linux.go) 和 [systemd 单元](../examples/bootstrap/worker.service)。将调用 Launch 的业务入口编译为 `/usr/local/bin/app-bootstrap`，准备 `app-worker` 用户、只读挂载点和受信父目录下按部署标识隔离的 Dest。启动时执行进程替换。宿主可在收到抢占通知时以 75 退出，示例单元不会重启该进程。

### 故障和观测

- 竞价实例注册遇到平台清单缺失、标签尚未同步或实例启动中时，SDK 复用原 BootID 有界重试。明确的身份、归属、构建或协议不匹配会立即拒绝。Worker 的 `Timing.RegistrationTimeout` 默认 10 分钟，宿主取消或凭据到期会提前结束。控制端仍从采购占位开始计算 `Deployment.ReadyTimeout`，注册重试不会重置它。
- `Inspect` 返回所有活跃节点和按创建顺序最近的 16 个已结束节点，`EndedNodes` 为保留的已结束节点总数。`NodeHistory(ctx, pool, before, limit)` 支持每页 1–100 条，首次传空字符串，后续传上页 `Next`，为空时结束。游标对应记录已清理时重新从首页查询。跨进程分别授权 `maintenance` 和 `node-history`。
- 每个在线会话保留最近一次非空采集的至多 16 个有效指标和接收时间，空心跳不会清除样本。指标不会持久化。HTTP 管理响应超过 1 MiB 时优先省略指标并标记 `MetricsOmitted`。纯控制数据仍超限时请求失败。
- `EndedNodeRetention` 默认为零，保留历史。显式设置正时长后至少保留一小时，维护时清理过期节点和对应的操作、竞价会话、已投递通知与过期采购记录。未结束节点、尚未失效的会话、待投递通知、云退避及连续部署失败的必要证据均受保护。此设置不影响任务历史。

- 控制租约过期后拒绝旧控制请求。原副本重新竞争，核实队列范围、未完成任务类型和快照，再按新代次发放授权。旧 Worker 先收尾再重新登记。池级暂停指令随运行快照恢复。热更新池配置不会重置暂停状态。
- 有兼容任务却持续不领取的常驻会话先撤权。确认停领、等待复查窗口后，下发不带许可的 Run 触发自检。人工 Pause 只能由显式管理指令恢复。指令超时默认取心跳超时，排空超时默认 10 分钟，只报告排空阻塞，不强杀在途任务。
- 实例销毁先登记操作，再调用平台。未确认释放仍占用名额。只有归属核实且实例仍为运行或停止状态才可重发同一操作。自动调用最多 4 次，退避从 5 秒翻倍，并遵守更长的 RetryAfter。权限、参数、计费拒绝会暂停自动调用。排查后可按 `Inspect` 返回的 `NeedsAttention`、`RetryAt` 和原始归属调用 `Recycle`。空清单不能证明释放。
- 将有缓冲的通道传给 `engine.Dependencies.Events`。宿主从中读取健康原因、指标、伸缩决定、控制租约及云操作结果。通道满时丢弃事件，不能用它判断唯一终态。等 Engine.Run 返回后再关闭通道。指标与健康原因仅传可公开的值。

## 生产接入与切换

### 控制端只带需要的能力

两端各用自己的数据库连接调用 [SingleTable](../postgres/examples/embedded/mapping/queue.go)，共享池、队列名、类型和 List。没有截止时间时，[控制端](../postgres/examples/embedded/host/host.go)只传 `Mapping.Definition`。任何未终结候选只要投影非空 deadline，缺少过期写回的调度端就会拒绝该查询。若业务需要截止时间，控制端补上 Finish，保证没有在线 Worker 时也能终结过期任务。执行端始终要求 Load、Finish 和 Handler。

启动后需要更新策略时，先调用 `pghost.PrepareMapped` 或 `pghost.Prepare`。这一步访问数据库核实实际队列范围。保留返回的装配对象，调用 `Validate` 做本地预检，再用 `Start` 启动首池。修改策略时构造新值，替换切片、映射和指针指向的配置，避免原地改动在用值。

```go
next := prepared
next.Pool.Retry.MaxAttempts = 4
if err := next.Validate(); err != nil {
    return err
}
retired, err := next.Apply(ctx, controller)
if err != nil {
    return err
}
prepared = next
<-retired.Done
```

更新失败不会覆盖当前资源池。切换任务库或路由映射时重新装配，跨队列范围使用引擎的 SwitchQueue。新增资源池可另行 Prepare 后 Apply 到同一个控制器。宿主仍负责配置来源、凭据、版本和运维授权。

### 发布、停机与迁移

1. 发布前显式执行两组迁移，任务库升级至 007。用 `pgqueue.Preflight(ctx, cfg.Queue, table)` 只读校验迁移记录和当前全部候选。先停旧领取及采购，确认旧执行权、原有业务写入和云实例处置情况。只把需要保留失败次数、退避或历史终态的任务交给 Adopt。普通待执行行由 List 直接发现。
2. 新服务以 StartPaused 首次挂载，更新后台列表、批量操作和旧补偿脚本。业务行处于 pending 时仍可能已经被领取。按执行状态筛选须先使用 task_runtime 关联查询，再分页。零常驻项目将领域依赖的修复任务放到常驻服务，保证冷启动之前也能产生就绪任务。
3. 同一套 [WorkerBindings](../postgres/examples/embedded/worker.go) 接收常驻身份或竞价 Guest 和构建信息。仅使用宿主退出上下文时，示例 `RunWorker` 通过 `worker.RunManaged` 给出 30 秒排空时间。需主动控制时保留 Worker 句柄，计划内停机先调用 Shutdown，等待 Run 返回后再释放连接。新版本获得自己的启动身份。先恢复领取和自检，检查 Preview，再开放采购。回退时反向停领、排空、同步事实，再切换消费者。
4. 文件写到独立尝试目录，在 Finish 同一事务条件写入引用和审计。参见[写回失败与输入版本变化](../postgres/integration/publication_test.go)。未引用文件可能留在存储中，按业务保留策略核实后再清理。删除输入前先关闭重开入口，确认取消和外部访问均已结束。

### 生产映射与启动

[导出表示例](../postgres/examples/embedded/mapping/queue.go)依赖 `id` 主键、有效的非空版本与优先级。满足这些条件才可显式开启单路由有界领取。上线前按实际筛选条件验证索引，例如导出表可使用以下索引。

```sql
CREATE INDEX exports_pending ON exports
    (priority DESC, ready_at ASC NULLS FIRST, id COLLATE "C")
    WHERE status = 'pending';
```

[Linux 入口](../examples/bootstrap/launch_linux.go)由镜像传入受信公钥、独立版本目录的绝对路径、只读制品挂载点和最小环境。若需报告安装进度，由宿主提供实例标识并将 `BootstrapConfig.Report` 绑定到已认证客户端的 `ReportDeployment`。成功后 exec 替换入口进程。Worker 从自己的宿主接收配置对象，控制端长期凭据不进入制品。[子进程测试](../examples/bootstrap/launch_linux_test.go)实际执行已签名的测试程序并核对环境隔离。

### GORM 宿主

[独立消费示例](../integration/testdata/gorm/transaction_test.go)用新 Session 绑定 SDK 借出的 `*sql.Tx`，只在回调范围内使用，不改变原 GORM 根句柄。示例先写审计行，再按版本更新报表，通过 `pgqueue.Affected` 返回 ORM 的行数和错误。可用 `WithRequest` 绑定管理请求号与参数标识，提交结果不明时通过 `Receipt` 查询。首轮条件未命中，审计、业务行与 SDK 记录整体回滚。第二轮一起提交。三个 SDK 模块均不依赖 GORM。

已配置独立测试库时执行 `go test -count=1 -tags=gormcheck -run TestGORMHost ./integration`。测试临时创建外部 Go 模块，需要本地缓存或代理可以提供示例所用 GORM 和 PostgreSQL 驱动。

## 复查

先将 `YOMI_SPOT_TEST_DSN` 指向可创建独立 schema 的测试库。它只供集成测试读取。以下命令分别验证示例、已有表运维与接管，并发领取及采样。

```sh
go test -count=1 -v -run 'TestEmbeddedExport|TestEmbeddedMaintenance|TestRuntimeView|TestAdoptRescheduleAndInspectPage|TestRestartBudgetAndExecutionFacts|TestNodeHistoryPagingAndRetention|TestLeaseLossWithoutRestart' ./postgres/integration
go test -count=5 -v -run TestLargeBacklogConcurrentClaims ./postgres/integration
go test -run '^$' -bench BenchmarkMappedSample -benchtime=5x -benchmem ./postgres/integration
```

并发用例在一万条候选中同时启动四个 Worker，要求领取不同任务、续租和提交成功，最终余量为 9996。输出的最大领取和续租耗时包含数据库等待。实际领取仍按完整有序候选做分配，单次观测不能用于推算生产吞吐。

## 从业务表启动

宿主先运行任务库迁移并核对表投影。调度端用 `pghost.StartMapped` 继承表路由。Worker 端把认证后的控制客户端、运行参数和可选的实例身份放入 `worker.Bindings`，由 [tableworker.BindWorker](../postgres/pgqueue/tableworker/open.go) 补齐同一个池和任务源。已指定不同的池、任务源或处理器时返回错误。宿主仍决定何时调用 `worker.RunManaged` 以及排空时限。

腾讯云可通过 [cvm.Bind](../provider/tencent/cvm/binding.go) 传入一个账号地域、由宿主注入认证材料或客户端的配置，以及每种机型的 `Machine{Candidate, Template}`。返回的绑定直接放入 `pghost.Config.Providers`。不能再同时指定 Templates。异构机型通过绑定的 Workloads 明确各自路由。静态校验不访问云端，临时凭据的到期时间传递给引擎。镜像、制品、实例角色和认证通道仍由宿主准备。

接管前停止旧消费者并清空执行权。以小批次开启可串行化事务，调用 `AdoptBatchTx` 后在同一事务核对并更新对应业务行。任一行冲突须回滚整批。重复提交相同状态只在第一轮尚未尝试时接受。旧凭据和租约不会导入。
