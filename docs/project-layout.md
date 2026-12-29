# 竞价节点管理引擎目录规划

**当前进度**　三模块共用根目录的 `go.work`，最低 Go 版本均为 1.26.0。根模块提供[最小示例](../examples/minimal/main.go)、[混合池示例](../examples/mixed/main.go)和[进程内集成测试](../integration/runtime_test.go)，PostgreSQL 模块提供[数据库集成测试](../postgres/integration)，CVM 模块提供[离线与单台实机联调](../provider/tencent/cvm/integration/README.md)。付费测试尚未执行。

**同一仓库维护三个 Go 模块。** 核心统一发布，PostgreSQL 和腾讯云 CVM 适配器各自发布。常驻服务从 `engine` 接入，业务程序从 `worker` 接入。常驻 Worker 和竞价 Worker 共用一套业务代码。

| 模块路径 | 模块根目录 | 发布边界 |
| --- | --- | --- |
| `github.com/hwwadmin/yomi-spot` | 仓库根目录 | 引擎、Worker、协议、任务与存储契约、部署描述、云接口和轻量节点侧适配器 |
| `github.com/hwwadmin/yomi-spot/postgres` | `postgres/` | 状态存储与任务源可独立选用。任务源支持标准队列和已有业务表 |
| `github.com/hwwadmin/yomi-spot/provider/tencent/cvm` | `provider/tencent/cvm/` | 腾讯云实例管理与客户端适配，可独立升级云 SDK |

### 为什么在这里拆分

Go 官方把独立版本管理作为划分模块的主要依据，也指出单模块维护成本更低。包隔离决定编译时会引用什么，模块边界还决定依赖要求和发布单元。参见 [Go 模块与仓库组织](https://go.dev/doc/modules/managing-source)及[模块依赖图裁剪](https://go.dev/ref/mod#graph-pruning)。

| 候选方案 | 对接入方的影响 | 维护成本与判断 |
| --- | --- | --- |
| 全仓一个模块 | 可以通过选包避免编译未使用的客户端，但核心模块清单仍需反映适配器和测试的依赖 | 一次发布最简单。单独更新云 SDK 或数据库适配器仍需发整个 SDK 的版本 |
| 核心加两个可选模块 | 仅用 Worker 和自有队列时，SDK 的模块依赖不包含 CVM 客户端或 PostgreSQL 驱动 | 维护三个发布单元。调度和执行共用的契约仍能一起修改、验证和发布。采用此方案 |
| 引擎、Worker、协议、任务源逐个拆分 | 进程仍要组合多个共享契约模块 | 一次接单协议调整需要协调更多版本。第一期缺少相应的独立发布需求 |

**哪些包一起发布。** `engine`、`worker` 和 `protocol` 共用核心版本，运行中的两个进程仍可分批升级，按协议版本和能力协商兼容性。`pgstate` 与 `pgqueue` 共用 PostgreSQL 的驱动兼容验证和发布节奏，独立建表、授权和装配，接入方可只使用其中之一。

## 1. 当前目录

以下目录相对仓库根目录。每个 Go 包的单元测试与实现放在一起，树中只展开需要隔离的子包。

```text
yomi-spot/
├── README.md
├── LICENSE
├── go.work                         本地联调工作区
├── go.mod                          核心模块
├── engine/                         调度引擎入口、资源池配置、管理与查询
│   └── internal/
│       ├── planner/                容量试算、混合调度、节点选择
│       ├── session/                Worker 注册、准入、指令与确认
│       └── reconcile/              节点对账、操作执行、故障恢复
├── worker/                         Worker 骨架入口、业务模块、处理器
│   └── internal/
│       ├── lifecycle/              启动、自检、心跳、停领、排空、退出
│       └── execution/              领取、并发、执行、续期、提交、清理
├── protocol/                       两端共享的注册、指令、心跳和确认消息
├── controlhttp/                    可挂载的控制处理器与 HTTPS 客户端
├── task/                           任务源、需求采样、领取约束与恢复契约
│   └── tasktest/                   供接入方复用的任务源契约测试
├── state/                          引擎运行状态存储契约
├── deploy/                         制品描述、兼容性校验、验签与安装
├── provider/                       控制端云资源管理契约
│   └── tencent/
│       ├── guest/                  属于核心，节点身份与抢占信号
│       └── cvm/
│           ├── go.mod              腾讯云 CVM 模块
│           └── integration/        仅测试使用的双向 TLS 宿主、离线进程与付费联调
│               ├── installer/      镜像安装任务示例
│               ├── worker/         测试业务程序
│               └── internal/smoke/ 安装与启动逻辑
├── postgres/
│   ├── go.mod                      PostgreSQL 模块
│   ├── internal/pgutil/            schema 校验与迁移执行
│   ├── pgstate/                    引擎状态存储
│   │   └── migrations/             资源归属、会话、控制权和操作记录迁移
│   ├── pgqueue/                    标准队列与已有业务表
│   │   ├── tableworker/            已有表的类型化 Worker 装配
│   │   ├── internal/txqueue/       两种入口共用的事务与执行记录
│   │   └── migrations/             标准队列表与业务表辅助记录迁移
│   └── integration/                真实 PostgreSQL 契约与并发测试
├── internal/
│   ├── matching/                   路由与槽位匹配规则
│   ├── receipt/                    同一次提交或查证的本地结果传递
│   └── testkit/                    核心测试用的模拟云、时钟与故障注入
├── integration/                    核心联调，使用模拟实现
├── examples/                       以接入方视角编写的独立样例
│   ├── minimal/                    最小业务处理器与本地执行
│   ├── artifacts/                  长任务进度与多产物导出
│   └── mixed/                      同一资源池的常驻与竞价协作
└── docs/                           架构、接入、部署与调度设计
    ├── project-layout.md
    ├── architecture.md
    ├── worker.md
    ├── mixed-scheduling.md
    ├── worker-deployment.md
    ├── providers/
    │   └── tencent-cloud.md
    └── examples/
        └── transcode-worker.md
```

树中只有根目录、`postgres/` 和 `provider/tencent/cvm/` 设置 `go.mod`。`provider/tencent/` 只是目录，`guest/` 归入根模块，`cvm/` 使用自己的模块路径。接入方直接选择需要的包，第一期不设置聚合全部组件的根包，也不设置独立服务入口、配置读取目录、业务项目目录或未接入云厂商的空目录。

### 核心契约索引

| 包 | 声明入口 | 接入边界 |
| --- | --- | --- |
| `engine` | [Engine 与 Control](../engine/engine.go)、[Config](../engine/config.go)、[PoolConfig](../engine/pool.go)、[QueueSwitch](../engine/queue.go)、[Management](../engine/management.go) | 宿主注入实例和池参数，绑定已认证的通信入口。控制进程和回收云机器分开授权 |
| `worker` | [Worker 与 Control](../worker/worker.go)、[Bindings 与 Tuning](../worker/config.go)、[Module](../worker/module.go)、[Handler](../worker/handler.go)、[Guest](../worker/guest.go) | 宿主按一次运行装配依赖。业务处理器直接使用声明的输入、输出类型，准备、自检、采集和清理可选 |
| `protocol` | [身份与容量](../protocol/identity.go)、[领取能力与授权版本](../protocol/admission.go)、[注册](../protocol/registration.go)、[心跳](../protocol/heartbeat.go)、[指令与许可](../protocol/command.go) | 声明两端共享的值对象。消息不包含业务载荷、密钥或配置副本 |
| `task` | [Definition](../task/definition.go)、[TypedClient](../task/client.go)、[TaskSource](../task/source.go)、[Scheduler](../task/scheduler.go)、[DemandSource](../task/demand.go)、[Admission](../task/admission.go)、[DecideFunc](../task/dispatch.go)、[Recovery](../task/recovery.go) | 任务源按角色提供能力。常驻预留、领取与采购共享路由匹配约束 |
| `state` | [Store 与 Change](../state/store.go)、[运行记录](../state/records.go) | 池级控制权、按修订号原子写入、操作对账与恢复通知。只保存运行事实 |
| `deploy` | [Deployment、Compatibility 与 Report](../deploy/deployment.go)、[Install](../deploy/install.go) | 描述不可变制品、版本与安装进度，验签并发布制品 |
| `controlhttp` | [Handler、NewClient](../controlhttp/http.go) | 借用宿主的 HTTPS 与身份认证，在引擎与 Worker 之间传递控制消息 |
| `provider` | [Provider](../provider/provider.go)、[Inventory 与 Result](../provider/observation.go) | 按候选模板创建竞价节点，区分请求受理、云端确认与结果未知 |
| `provider/tencent/guest` | [Config 与 HTTPClient](../provider/tencent/guest/config.go) | 节点侧本机身份和抢占观察的访问参数 |
| `postgres/pgstate`、`postgres/pgqueue` | [控制状态库](../postgres/pgstate/config.go)、[队列配置](../postgres/pgqueue/config.go)、[标准角色](../postgres/pgqueue/roles.go)、[已有业务表](../postgres/pgqueue/table.go) | 独立装配。SQL 事务只在 PostgreSQL 模块内使用 |
| `postgres/pgqueue/tableworker` | [映射与处理器绑定](../postgres/pgqueue/tableworker/binding.go) | 仅执行端导入。绑定一次，`Bindings.Tasks` 自带处理器 |
| `provider/tencent/cvm` | [Config 与 Template](../provider/tencent/cvm/config.go)、[Client](../provider/tencent/cvm/client.go) | 宿主选择显式认证参数或已认证客户端。实现阶段对接 `provider.Provider` |

核心的[路由匹配](../internal/matching/match.go)由预留、领取与容量规划共用。PostgreSQL 的[事务边界](../postgres/pgqueue/internal/txqueue/transaction.go)和[执行记录](../postgres/pgqueue/internal/txqueue/records.go)只供 `pgqueue` 内部使用。

控制端内部按[容量试算](../engine/internal/planner/capacity.go)、[会话准入](../engine/internal/session/session.go)和[资源对账](../engine/internal/reconcile/operation.go)分工。Worker 内部通过[执行控制接口](../worker/internal/lifecycle/executor.go)和[执行快照](../worker/internal/execution/snapshot.go)衔接生命周期与任务执行。接入方只使用公开包。 自有状态存储通过 [state.Snapshot.Apply](../state/change.go) 合并变更，复用控制端的历史清理和维护规则。

**业务接入的最小边界。** 提交端和处理端共享 `task.Definition[I,O]`。`worker.Handler[I,O]` 接收上下文与业务输入，返回业务结果或错误。有内置处理器的执行端禁止重复传入 `Handlers`。宿主一次装配通信客户端与任务源交给 `Run`。`Module.Prepare` 只准备本次运行的业务资源，无权替换宿主依赖。

**自有队列的最小边界。** 已有 PostgreSQL 业务表按一个共享列表查询、每种映射两个读写回调接入。一种映射共三个回调。已有原生队列继续从 `TaskSource` 的 `Claim`、`Commit` 起步，按需增加采样和授权能力。详见[接入流程](./task-sources.md)。

## 2. 从接入方看，应该引入哪些包

| 使用位置 | 直接使用的包 | 宿主负责的工作 |
| --- | --- | --- |
| 常驻服务 | 核心的 `engine`、`deploy`。按需装配 `provider/tencent/cvm`、`postgres/pgstate` 和 `postgres/pgqueue` | 注入已解析的参数、云客户端、状态存储和需求采样，绑定通信与认证，管理引擎启停 |
| 常驻 Worker | 核心的 `worker` 与项目选定的任务源 | 绑定常驻身份、业务模块和依赖，启动骨架。使用自有队列时可以只依赖核心 |
| 腾讯云竞价 Worker | 沿用 `worker` 和相同任务源，按需装配核心中的 `provider/tencent/guest` | 取得实例身份与回收信号。使用标准任务源时增加 PostgreSQL 模块，仍无需 CVM 模块 |
| 任务提交端 | 采用标准任务源时使用 `postgres/pgqueue` 的任务客户端 | 提交任务、查询结果或取消。自有队列可以继续使用项目已有的生产者 |
| 项目自有队列 | 已有表使用 `pgqueue`，Worker 另导入 `tableworker`。其他可靠任务系统直接使用核心 `task` | 复用表映射或对接原生队列，无需实现 SDK 的事务存储接口 |
| 宿主通信层 | 核心的 `protocol` | 将现有网络入口和认证结果接到引擎与骨架。传输方式由宿主选择 |

`engine` 和 `worker` 各自拥有参数对象、校验、内存快照和启停逻辑。腾讯云认证参数仅由控制端适配器持有，业务参数和密钥由项目自行取得并按需绑定。SDK 不设置配置来源加载器、全局配置单例或配置持久化表。

## 3. 包之间怎样依赖

两个适配器模块彼此独立。`pgqueue` 已引用核心公开包 `protocol`、`task`。核心模块不导入适配器模块。适配器不跨模块引用 `internal` 包。涉及三者的装配交给接入方或独立验收项目。

| 导入方 | 可以依赖 | 边界 |
| --- | --- | --- |
| `engine` 及其内部包 | `protocol`、`task`、`state`、`provider`、`deploy`、`internal/matching` | 不导入 `worker`、具体云客户端、数据库实现或任何接入项目 |
| `worker` 及其内部包 | `protocol`、`task` | 不导入 `engine`、控制端状态库或云资源管理接口。节点环境能力由 `worker` 声明的 `Guest` 契约提供 |
| `postgres/pgqueue` | `protocol`、`task`、本包内部事务和数据库访问依赖 | 标准队列和已有业务表共用执行权控制，无需导入引擎或 Worker |
| `postgres/pgqueue/tableworker` | `pgqueue`、`worker`、`task` | 一次完成同类型的输入、处理和写回绑定。核心与 `pgqueue` 主包均不依赖该子包 |
| `postgres/pgqueue/internal/txqueue` | `task`、`protocol`、标准库 | 仅限 `pgqueue` 内部使用，接入项目无须实现存储读写接口 |
| `postgres/pgstate` | `state` 和数据库访问依赖 | 只负责控制端运行事实，不读取业务队列 |
| `provider/tencent/cvm` | `provider`、腾讯云客户端 | 控制端发起实例操作，仅使用宿主明确注入的认证材料 |
| `provider/tencent/guest` | `worker` 的节点环境契约与 Go 标准库 | 与 `cvm` 为同级目录。只读取本机身份与中断信号，不导入云客户端，不读取配置或凭据 |

`protocol`、`task`、`state`、`provider` 和 `deploy` 分别持有本领域的公开数据与契约。跨包只传最小必要值。例如部署计划从 `deploy` 进入引擎，云平台创建请求只取得部署标识和所需资源参数。注册消息只携带版本、身份和运行事实，不传任务载荷或数据库句柄。

**避免 Go 包循环依赖。** 外层入口将公开参数转换为内部输入，并把需要的操作传给内部包。`engine/internal/planner` 不回引 `engine`，`worker/internal/execution` 不回引 `worker`。对外函数签名不暴露内部包类型。适配器依赖契约，核心通过宿主注入的接口使用适配器。

**测试依赖也按模块隔离。** `go mod tidy` 会检查测试及绝大多数构建标签下的导入。仅给根目录的联调用例加构建标签，仍可能把可选依赖带回核心。真实数据库用例放在 `postgres/integration`，云端用例放在 `provider/tencent/cvm/integration`。真实外部资源测试单独显式启用。详见 [Go 的模块整理规则](https://go.dev/ref/mod#go-mod-tidy)。

## 4. 关键行为由哪个目录负责

### 混合调度

以[常驻优先、竞价补位](./mixed-scheduling.md)为例，沿一次调度到领取、排空的路径划分责任。

| 顺序 | 目录 | 负责的决定 |
| --- | --- | --- |
| 1. 汇总需求 | `task` 的采样契约和实际任务源 | 提供可领取工作量、有效在途与已经计入需求的收尾占用。零 Worker 时仍能采样 |
| 2. 规划容量 | `engine/internal/planner` | 输入同一时点的需求、会话和资源快照，计算竞价并发、采购缺口及应保留或排空的节点。只输出计划与理由 |
| 3. 执行计划 | `engine/internal/reconcile` | 复核控制权、预算和资源归属，登记幂等操作，经 `provider` 购机或回收。常驻机器不进入销毁路径 |
| 4. 控制会话 | `engine/internal/session` 与 `protocol` | 签发有期限和代次的接单许可，调整每个会话的竞价额度，分别核实停领确认和排空确认 |
| 5. 管理执行 | `worker/internal/lifecycle` 与 `worker/internal/execution` | 执行许可和停领指令，控制并发与预取，维护在途计数，协调已有任务收尾 |
| 6. 最终领取 | `task` 与实际任务源 | 骨架注入 SDK 的常驻优先判断。适配器在同一事务读事实、调用判断、登记预留和执行占用。仅能控制预取的来源须显式声明限制 |

引擎决定竞价并发上限，`task` 的分配规则计算每个请求能领取哪些任务，任务源保证并发请求无法重复使用同一份额度。严格模式下，授权发布未确认时禁止开放新增额度。业务处理器无需区分机器来源。

### 两套 PostgreSQL 存储

| 目录 | 负责存储的数据 | 替换影响 |
| --- | --- | --- |
| `postgres/pgstate` | 节点归属、控制权、会话代次、操作进度、实际采购和回收记录 | 换业务队列时继续使用 |
| `postgres/pgqueue` | 标准队列保存输入与结果。已有表保留领域数据，辅助表记录授权、执行权、重试和原操作决定 | 宿主按使用的入口执行迁移，自有原生队列可以省略 |

两者可共用数据库实例，分别管理 schema、迁移版本和权限。控制端会话决定谁有权领取，任务源保留完成原子领取所需的最小授权事实。两套实现无需跨库事务或直接访问对方的表。接入方负责执行所选组件的迁移，SDK 不在启动时隐式改表。

### 部署与项目边界

`deploy` 定义制品标识、平台、摘要、协议兼容性和部署计划校验。`engine` 决定目标版本和替换顺序。`provider/tencent/cvm` 把创建计划映射到云资源操作。制品构建上传、镜像中的安装任务、系统服务单元和业务配置获取留在接入方的发布流程，详见[自动部署与启动](./worker-deployment.md)。

`docs/examples/` 存放业务推演，`examples/` 将来提供只依赖公开包的接入样例。项目的真实业务表、状态机、专属队列适配器和发布脚本都留在项目仓库。新增一种业务无需修改 SDK 的目录结构。

## 5. 联调、版本与发布

### 本地开发与持续集成

- **本地联调。** 根目录 [go.work](../go.work) 关联 `.`、`./postgres` 和 `./provider/tencent/cvm`。三个 `go.mod` 均不添加本地 `replace`。数据库测试驱动由 [postgres/go.mod](../postgres/go.mod) 声明，腾讯云官方客户端与限流依赖仅由 [CVM 模块](../provider/tencent/cvm/go.mod) 引入。
- **逐模块检查。** 发现仓库中的每个 `go.mod`，分别以其目录为工作目录，设置 `GOWORK=off` 后执行 `go mod tidy -diff`、`go test ./...` 和 `go vet ./...`。根目录的一次测试无法覆盖嵌套模块。三个模块各自提交需要的依赖校验文件。
- **验证未发布的组合。** 工作区只在本地为指定候选版本映射源码。先在仓库内准备好第三方依赖缓存，再运行 `go test -tags modulecheck -count=1 -run TestIndependentModules ./integration`。测试按三个模块边界生成临时文件代理，使用独立的空模块缓存、关闭工作区，构建候选模块全部包和五个临时外部项目。离线代理不连接校验和服务，候选包只用于测试，不将其摘要写入仓库或宿主的共享模块缓存。
- **验证接入方视角。** 在仓库外使用干净的临时消费项目，按下表组合公开版本。分别查看 `go list -m all` 的模块列表和 `go list -deps ./...` 的包列表，核对依赖范围与编译结果。涉及多模块的联调不放在核心的测试代码中。

| 消费项目 | 应选中的本仓库模块 | 重点验证 |
| --- | --- | --- |
| 自有任务源的常驻 Worker | 核心 | 无数据库驱动或腾讯云 SDK 依赖 |
| 自有任务源的腾讯云竞价 Worker | 核心 | 可用 `guest`，无需 CVM 购机客户端 |
| 使用标准任务源的 Worker | 核心、PostgreSQL | 仅装配 `pgqueue`，不需要控制状态表或 CVM 模块 |
| 使用已有业务表的 Worker | 核心、PostgreSQL | 额外导入 `tableworker`，调度端只使用 `pgqueue` 和过期写入绑定 |
| 腾讯云控制端，自有状态存储与任务源 | 核心、CVM | 不需要 PostgreSQL 模块 |
| 腾讯云控制端，使用配套存储和任务源 | 核心、PostgreSQL、CVM | 校验两个适配器组合时实际选中的核心版本，覆盖注册、领取、停领和回收 |

### 发布规则

当前联调候选为 `v0.1.0-rc.1`。发布前先核对三个模块的源码、标签与子模块依赖。核心标签可下载后，分别在两个子模块设置 `GOWORK=off`，运行 `go mod tidy` 写入实际发布版本的校验和，再独立测试、提交和发布两个子模块。候选标签尚不可下载时请使用上面的文件代理测试。三者发布到相同版本后，将 `YOMI_SPOT_RELEASE_VERSION` 设置为该版本并再次执行模块验证命令。此时会使用宿主的 Go 代理和校验策略，跳过本地文件代理。

子模块使用相对仓库根目录的路径作为 Git 标签前缀。以下为格式示例，未发布任何版本。参见 [Go 模块版本标签规则](https://go.dev/ref/mod#vcs-version)。

| 模块 | 示例标签 | 何时需要发版 |
| --- | --- | --- |
| 核心 | `v0.1.0` | 引擎、Worker、协议、节点侧轻量适配或公开契约有变化 |
| PostgreSQL | `postgres/v0.1.0` | 存储、队列或数据库迁移有变化 |
| 腾讯云 CVM | `provider/tencent/cvm/v0.1.0` | 实例管理、平台请求映射或客户端依赖有变化 |

适配器声明经过验证的核心最低依赖版本。升级腾讯云客户端且未修改共享契约时，只发布 CVM 模块。引入新核心能力时先发核心，按需升级适配器。Go 会为同一模块路径选择满足依赖图要求的版本，适配器组合验证还要检查最终选中的版本，不能假定各自使用独立的核心副本。参见 [Go 最小版本选择](https://go.dev/ref/mod#minimal-version-selection)。

模块版本、进程间协议版本和数据库迁移版本分别管理。滚动发布时验证新旧控制端与 Worker 的兼容组合，不能用相同的 Git 标签代替协议协商。后续增加云平台时，若引入独立厂商 SDK 和发布需求，按相同原则增加控制端适配器模块。

## 6. 实现顺序与验收

按[第一期实施计划](./implementation-plan.md)逐批推进。步骤 01–03 验证调度规则，04–06 接通引擎和 Worker，07–11 验证数据库事务与恢复，12–13 接入腾讯云。

| 阶段 | 涉及目录 | 通过条件 |
| --- | --- | --- |
| 1. 调度试算 | `internal/matching`、`engine`、`engine/internal/planner`、`task`、`provider`、`internal/testkit` | 不连接云和数据库，验证零常驻、混合负载、常驻掉线补位、排空收尾和反弹复用 |
| 2. 两端运行 | `protocol`、`engine/internal/session`、`worker` 及其内部包、`examples/minimal` | 同一处理器在两种 Worker 上复用，旧代次失效、停领和排空可以单独确认 |
| 3. 一致性与恢复 | 核心的 `state`、`task/tasktest`、`engine/internal/reconcile`、`integration` 及 `postgres` 模块 | 模拟云与真实测试数据库验证并发领取、提交查证、控制端切换、节点对账和零台恢复 |
| 4. 腾讯云部署 | 核心的 `deploy`、`provider/tencent/guest` 和 `examples/mixed` 及 `provider/tencent/cvm` 模块 | 核心样例用模拟实现，真实云端联调验证部署、准入、抢占和回收。常驻机器不发起云端销毁请求 |

本地时序测试使用 `testing/synctest`，内存任务源和模拟云集中在 `internal/testkit`。[共享任务源断言](../task/tasktest/assert.go)由两种真实 PostgreSQL 入口复用。数据库测试使用真实时间、独立连接与隔离 schema，付费云联调另行执行。
