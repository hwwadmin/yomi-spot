# 竞价节点管理引擎（yomi-spot）

**yomi-spot** 是面向竞价节点的 Go SDK。调度引擎嵌入接入方的常驻服务，统一调度节点和 Worker。业务方基于 SDK 提供的 Worker 骨架实现任务处理、参数配置与采集。

**当前进度**　[实施计划](./docs/implementation-plan.md) 中 01–12 和接入优化 14–85 已有实现和测试。两种任务源使用真实 PostgreSQL 验证，腾讯云 CVM 使用离线平台、签名制品和独立 Worker 子进程验证。步骤 13 的[单台联调入口](./provider/tencent/cvm/integration/README.md)已提供，真实购机、镜像开机、平台抢占与释放仍待实测。

## SDK 形态

- **调度引擎嵌入常驻服务。** 接入方管理常驻服务和引擎的启停。引擎决定部署哪个版本、何时扩缩容，以及每个 Worker 何时接单、暂停、排空和退出。
- **SDK 提供完整的 Worker 生命周期。** 业务方把处理器和所需扩展注册到 Worker 骨架，编译成可独立部署的业务 Worker。节点上的骨架执行调度指令，统一管理初始化、注册、心跳、执行、恢复和退出。SDK 无需单独部署服务或代理。
- **配置由接入方写入。** SDK 提供配置对象和参数校验。配置来自哪里、如何加载、何时更新或轮换凭据，均由接入方决定。SDK 不读取配置源。
- **参数仅保存在当前实例的内存中。** SDK 不保存配置副本到文件或数据库，不输出原始参数。每个宿主启动时都要重新注入。节点、任务和租约等运行记录与配置分开管理。

## 一个资源池可以有零个或多个常驻 Worker

常驻服务负责运行调度引擎。常驻 Worker 负责执行任务，每个池可以独立选择是否配置。两类 Worker 使用同一套骨架、任务源和管理接口。

| 资源池 | 有任务时 | 空闲时 |
| --- | --- | --- |
| 零常驻 Worker | 常驻服务持续采样，从零创建竞价节点 | 竞价保温台数和全池最低槽位均为零时，可缩至零台 |
| 一个或多个常驻 Worker | 新任务优先留给能处理它的常驻空槽，持续积压时开放竞价额度并按缺口扩容 | 竞价先停领，已有任务完成后回收多余机器。常驻继续在线 |

引擎统一管理常驻与竞价 Worker 的注册、接单、心跳、暂停、恢复、排空、停止和观测。常驻机器由接入方维护，SDK 只对自己创建并核实归属的竞价节点执行云端回收。详见[总体架构](./docs/architecture.md)。

严格混合调度时，SDK 在每次领取前为兼容的常驻空槽保留任务，竞价 Worker 只领取剩余部分。标准队列与自有任务源共用分配规则，适配器负责在实际领取事务中落实分配结果。详见[混合调度策略](./docs/mixed-scheduling.md)。

## 接入方式

**同一版本的 SDK 可以接入不同业务。** 资源池名称、任务类型、输入输出、业务指标和结果生效规则由各项目定义。项目在自己的仓库里完成装配和适配，接入新业务无需给引擎添加专用分支。

首次接入时，宿主将调度引擎嵌入常驻服务，选定任务源，装配 Worker 依赖并准备发布流程。业务代码共享 [`task.Definition[I,O]`](./task/definition.go)，绑定 [`worker.Handler[I,O]`](./worker/handler.go)。处理函数接收上下文和输入，返回业务结果或错误。自检、采集和清理按需注册。

第一期重点支持两种 PostgreSQL 接入方式。宿主按角色注入 `*sql.DB`，在 [`PoolConfig.Retry`](./engine/pool.go) 统一配置业务重试。SDK 负责领取事务、常驻优先、执行权、未执行任务的异常终结与结果查证。详见[任务源接入指南](./docs/task-sources.md)。

- **[标准队列](./postgres/pgqueue/roles.go)** 一次绑定取得类型化客户端。支持普通提交、同库事务提交、查询、等待和取消，业务方无需实现队列回调。
- **[已有业务表](./postgres/pgqueue/table.go)** 保留原生产入口。单种任务提供 `List`、`Load`、`Finish` 三个回调，常驻服务用 `pghost.StartMapped`，执行端用 `tableworker.OpenSingle`，可选传入一份 `tableworker.Options` 设置工作目录、超时和错误分类。按需通过 [TableManager](./postgres/pgqueue/manager.go) 查询进度、取消、重跑和查看历史。所有消费者须共享同库执行权。
- 已有其他可靠任务系统时，保留 [`TaskSource`](./task/source.go) 扩展，按需补充采样和授权能力。

- **调度引擎**根据各池需求决定节点数量、部署版本和 Worker 的目标状态。
- **Worker 骨架**依据目标状态控制接单、并发、取消、结果确认、排空和退出，按任务源能力管理续期。
- **业务扩展**定义参数来源、业务依赖、处理器和自定义采集项。
- **云平台适配器**封装各平台的竞价采购、实例查询、回收和中断通知。

### 装配和运维

- [生产接入与切换](./docs/embedded-integration.md#生产接入与切换)涵盖配置预检、热更新、Worker 主动排空、管理事务和 GORM 宿主示例。已有表切换前用 `pgqueue.Preflight` 全量校验。仅在数据库能保证候选唯一且字段合法时，单路由可设置 `Table.UniqueCandidates`。评估并发规模前请看[持续负载记录](./docs/sustained-load.md)，特别是单池排队时间和领取许可的有效期。

- 控制端用 [pghost.Start](./postgres/pghost/start.go) 启动内置队列，用 `pghost.StartMapped` 接入已有表。二者都返回已挂载首池的 [Controller](./engine/start.go)，宿主可以直接注册控制路由、查询和更新池、等待退出或主动关闭。自有任务源用 `engine.Start`。
- 首次部署可设置 `PoolConfig.StartPaused`。用 `SetMaintenance` 同时切换停领和伸缩，或分步恢复领取、检查容量、试算再恢复伸缩。停领期间不新增采购。跨进程运维可选用 [managementhttp](./managementhttp/http.go)，与 Worker 通道独立授权。
- [接入指南](./docs/embedded-integration.md)包含两端依赖、重启停领、指定节点回收及真实 PostgreSQL 验证步骤。需要在业务列表按运行状态筛选时，先关联 [task_runtime](./postgres/pgqueue/migrations/006_runtime_expiry.sql) 再分页。

### 接入长任务

[分批导出示例](./examples/artifacts/export.go)用一个处理器生成数据和汇总两份文件。[真实数据库用例](./postgres/integration/artifacts_test.go)展示已有表如何在同一事务中取消或重开任务，如何只引用成功提交的那一组产物。

宿主可把 [controlhttp.Handler](./controlhttp/http.go) 挂到已有 HTTPS 服务，向 Worker 注入 `controlhttp.NewClient` 返回的客户端。发布端可用 [deploy.Publish](./deploy/publish.go) 从可执行文件生成签名清单，注入签名器和上传函数。镜像安装任务可调用 [deploy.Install](./deploy/install.go) 验签并安装。监听、身份认证、配置来源、挂载和服务启动由接入方控制。

**现有库升级请先执行 `pgqueue.Migrate` 至 009。** [迁移 007](./postgres/pgqueue/migrations/007_management_receipts.sql) 新增管理请求回执。 运行视图增加 `reclaim_pending`，失租后尚未回收的任务不会被算作运行中。已有表的 `Finish` 仅在返回 `Written` 时保留事务内写入。 [迁移 004](./postgres/pgqueue/migrations/004_history.sql) 增加尝试序号、查询索引和空领记录清理时间。已有大表请先在副本验证迁移耗时和锁影响。

## 已有业务表的双端接入

[迁移 009](./postgres/pgqueue/migrations/009_result_expiry.sql) 为内置队列启用按保留期清理过期结果正文。已有业务表可选择独立额度并行领取和单行写回。启用条件见[任务源](./docs/task-sources.md)，500 个动态竞价和混合 Worker 的测试口径见[持续并发验证](./docs/sustained-load.md)。

[导出任务示例](./docs/embedded-integration.md)把同一份表映射交给常驻服务和 Worker。示例包含独立连接池、HTTPS 控制、实际文件产物、批量状态查询入口和故障处理说明。节点宿主可用 [deploy.Bootstrap](./deploy/bootstrap.go) 一次完成引导，启动方式由宿主注入。

已有表的 `Finish` 从 `TableResult.Execution` 读取执行者、执行次数和时间。需要重置非活动轮次的重试预算时，在业务事务内调用 `RestartTx`。只调整退避时间用 `RescheduleTx`。详见[任务管理](./docs/task-sources.md)。

`SetResidentMaintenance` 按常驻身份持久停领，`SetIntent` 只控制当前会话。Worker 可选用 `CreateWorkRoot` 创建缺失目录，通过 `Bindings.Events` 区分处理器完成、提交查证、失权与归还。自定义状态存储可以直接调用 `state.Snapshot.Apply` 合并变更。

控制租约过期后，引擎会重新竞争并恢复快照。竞价实例回收失败时先核实归属再有限重试。宿主可接收 `engine.Dependencies.Events`，并用 `Inspect` 核对受阻的回收操作。事件不落库。

PostgreSQL 控制状态按变更记录写入，旧会话单独归档。**从旧库升级到状态迁移 003 时，先停用同一 schema 的全部旧控制器，释放租约或等租约到期，再执行 `pgstate.Migrate`。** 详见[升级与历史查询](./docs/embedded-integration.md#控制状态升级与会话历史)和[优化前后实测](./docs/control-state-performance.md)。

## 本地运行

在仓库根目录执行以下命令。最小示例用 [`worker.Bind`](./worker/bind.go) 绑定整数平方处理器，常驻 Worker 领取输入 7，提交结果 49 后退出。集成测试再加入模拟竞价节点，验证积压扩容、停领、排空和回收。

```sh
go run ./examples/minimal
go test -count=1 ./integration
```

[示例](./examples/minimal/main.go)中的内存任务源、状态存储和本地控制通道只用于演示。实际接入时由宿主注入这些依赖、认证结果和配置，详见[Worker 接入指南](./docs/worker.md)。

## 开发工作区

根目录的 [go.work](./go.work) 关联下列三个模块，统一使用 Go 1.26.0 作为最低版本。

| 模块 | 目录 | 职责 |
| --- | --- | --- |
| 核心 | [仓库根目录](./go.mod) | `engine`、`worker`、通信协议、共享契约与轻量节点侧适配器 |
| PostgreSQL | [postgres](./postgres/go.mod) | 控制状态存储、标准队列与已有业务表映射 |
| 腾讯云 CVM | [provider/tencent/cvm](./provider/tencent/cvm/go.mod) | 腾讯云实例管理 |

在仓库根目录检查全部模块时，显式列出三个目录。

```sh
go test ./... ./postgres/... ./provider/tencent/cvm/...
go vet ./... ./postgres/... ./provider/tencent/cvm/...
```

三个模块的 `go.mod` 均不含本地替换。仓库通过 `go.work` 联调核心候选版本 `v0.1.0-rc.1`。该编号用于发布前验证，尚未发布到远端。外部项目按角色选择依赖，数据库驱动由宿主选择并注入 `*sql.DB`。

准备好第三方依赖缓存后运行 `go test -tags modulecheck -count=1 -run TestIndependentModules ./integration`。[外部项目测试](./integration/modules_test.go)通过临时文件代理加载三个独立模块，并在空模块缓存、`GOWORK=off`、无 `replace` 的消费项目中检查五种组合。完成[分模块发布](./docs/project-layout.md#发布规则)后，可将 `YOMI_SPOT_RELEASE_VERSION` 设置为实际的共同版本，以宿主 Go 环境重新下载验证。

### PostgreSQL 验证

将测试进程的 `YOMI_SPOT_TEST_DSN` 指向可创建 schema 的独立测试库，执行 `go test -count=1 -v ./postgres/integration`。未设置该变量时，数据库用例会跳过。每个用例使用随机 schema、独立连接池和测试结束清理。测试包含故障注入，勿使用生产库。SDK 本身不读取环境变量。

[两种入口的装配示例](./postgres/integration/fixture_test.go)包含迁移、队列范围核对和业务表的三个回调。[混合池测试](./postgres/integration/lifecycle_test.go)展示如何启动引擎和 Worker，模拟提交回包丢失并核对排空与回收。

### 腾讯云离线验证

执行 `go run ./examples/mixed` 查看常驻优先与竞价扩缩容。执行 `go test -count=1 -v ./provider/tencent/cvm/...` 核对官方 Go SDK 的请求参数、模拟实例创建、独立进程自动安装、双向 TLS 注册、排空和回收。`go test -count=1 ./worker/... ./integration` 覆盖抢占时停领、任务归还和常驻接手。

付费测试默认跳过。[联调说明](./provider/tencent/cvm/integration/README.md)包含镜像服务单元、构建命令、认证条件、限价和残留资源核验方法。

## 设计文档

- [第一期实施计划](./docs/implementation-plan.md) — 基础实现、接入优化和回归用例
- [Worker 骨架与业务接入指南](./docs/worker.md) — 从最小处理器到自有任务系统，按需选用扩展
- [任务源接入与常驻优先分配](./docs/task-sources.md) — 标准队列、已有业务表和原生任务源扩展
- [PostgreSQL 全流程审查与接口修订](./docs/postgres-task-lifecycle-review.md) — 异常终结、一次绑定、候选查询和池级重试
- [早期任务源方案审查](./docs/task-source-options-review.md) — 三个回调的适用条件与内部事务边界
- [从任务提交到竞价节点回收](./docs/task-lifecycle-review.md) — 两种任务源的 9 份任务推演、故障场景与可复用的接入工作
- [任务源审查与修订对照](./docs/task-source-integration-review.md) · [前期接口审查](./docs/integration-review.md)
- [常驻与竞价 Worker 混合调度](./docs/mixed-scheduling.md) — 常驻优先领取、积压扩容、忙时停领与排空回收
- [Worker 自动部署与启动](./docs/worker-deployment.md) — 从创建节点、获取配置和密钥到首次接单
- [总体架构与接入契约](./docs/architecture.md)
- [腾讯云提供商与 Worker 部署](./docs/providers/tencent-cloud.md)

## 开源声明

本项目采用 [Apache License 2.0](./LICENSE) 开源。
