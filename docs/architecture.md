# 架构与调度

[返回首页](../README.md) · [任务源接入](./task-sources.md) · [Worker 开发与部署](./worker-deployment.md)

## 一份任务怎么流转

以 PostgreSQL 为例，业务服务写入任务，引擎决定谁可以接单，Worker 直接从任务库领取输入并提交结果。大文件保存在业务存储里，任务只携带引用。

```mermaid
flowchart LR
    App[业务服务] -->|提交任务| Queue[PostgreSQL 任务库]
    Worker[常驻或竞价 Worker] -->|领取、续租、提交| Queue
    Worker <-->|注册、心跳、接单许可| Engine[常驻服务内的调度引擎]
    Engine -->|采样、授权| Queue
    Engine -->|保存运行记录| State[控制状态库]
    Engine -->|创建、回收竞价实例| Cloud[云平台]
```

接入方提供数据库连接、配置、凭据和 HTTPS 服务。调度端通过 [controlhttp.Handler](../controlhttp/http.go) 识别已认证的 Worker。远程运维使用独立的 [managementhttp.Handler](../managementhttp/http.go)，按操作和资源池授权。每次启动重新注入配置，状态库保存控制租约、会话、暂停状态和云操作等运行记录。

## 接单与扩缩容

一个[资源池](../engine/pool.go)把一组任务和能执行它们的 Worker 放在一起管理。一个槽位代表能同时执行的一份任务。登记的槽位要等 Worker 注册、自检通过并获准后才能使用。

- **接单。** 混合池默认使用 `AtomicReservation`。每次领取时，任务源为能处理该任务的常驻空槽预留工作。例如有 5 份同类任务、2 个可用常驻空槽，竞价 Worker 最多能领其余 3 份，还要受自身额度限制。
- **扩容。** 引擎按任务类型匹配需求和容量，考虑正在启动的机器，再按缺口采购。没有常驻 Worker 时也能从零启动。[伸缩策略](../engine/config.go)要求 `MaxSpotNodes` 为正，`MaxPurchasesPerHour` 为零表示不设每小时采购上限。
- **回收。** 需求回落并满足缩容窗口、最短运行和空闲时间后，竞价 Worker 停领，等在手任务结束再退还实例。排空超时只告警。`MinSpotNodes` 和 `MinSlots` 都为零时允许缩至零。常驻机器由接入方维护。

## 故障时看哪项记录

| 情况 | 处理方式 |
| --- | --- |
| 控制器重启或失去控制租约 | 重新取得租约并恢复快照后才能发放新授权。检查 [Inspect](../engine/management.go) 中的会话、心跳和 `Blockers` |
| Worker 中断或提交响应丢失 | 任务源核实执行权和原请求结果。未完成任务可归还或等租约过期后恢复。外部副作用由业务保证幂等 |
| 创建或退还响应不明 | 未确认释放前持续占用名额。按 `Owner`、实例 ID 和创建操作核对云端记录。空清单不足以证明释放 |
| 异常采购 | 用 `SetScalingPaused` 暂停自动扩缩容，让控制器继续对账。检查 `UnconfirmedCreates`、`TerminationsPending` 和节点的 `NeedsAttention` |

## 上线和维护

1. 首次挂载可设置 `StartPaused: true`。先用 `SetClaimsPaused(ctx, pool, false)` 恢复领取，检查常驻容量，用 `Preview` 试算采购，再用 `SetScalingPaused(ctx, pool, false)` 恢复伸缩。暂停期间仍会处理抢占和已登记的云操作。
2. `SetMaintenance` 同时暂停或恢复整池领取和伸缩。计划维护单台常驻机器用 `SetResidentMaintenance`，重启后仍生效。`SetIntent` 只作用于当前会话。维护前确认已停领且在手任务清零。
3. 指定退机时，从 `Inspect` 同一条节点记录取得 `Owner` 和 `Instance`，调用 `RequestRecycle`。请求受理后继续查到释放确认。若仍有需求，自动伸缩可能补购。
4. 同一队列范围内用 `ApplyPool` 更新池，等待返回的 `Retirement.Done` 关闭后再释放旧依赖。跨范围切换用 [SwitchQueue](../engine/switch.go)，先停止旧提交和领取，核实排空或交接。
5. [Controller.Close](../engine/start.go) 只停止当前副本。若要退还机器，先完成回收。等 `Close` 或 `Wait` 返回后，宿主再关闭数据库连接池。

## 模块与本地检查

[go.work](../go.work) 关联 [核心 SDK](../go.mod)、[PostgreSQL](../postgres/go.mod) 和 [腾讯云 CVM](../provider/tencent/cvm/go.mod) 三个 Go 模块。外部项目按需引入，云端实例管理依赖只需放在调度端。仓库内的版本替换仅用于本地联调。

在根目录运行以下命令。数据库用例需要[独立测试库](./task-sources.md)，付费云测试默认跳过。

```sh
go test -count=1 ./... ./postgres/... ./provider/tencent/cvm/...
go vet ./... ./postgres/... ./provider/tencent/cvm/...
```
