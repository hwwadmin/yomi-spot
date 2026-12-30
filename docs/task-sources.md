# 任务源接入

[返回首页](../README.md) · [架构与调度](./architecture.md) · [Worker 开发与部署](./worker-deployment.md)

| 业务现状 | 提交任务 | 启动调度端 | 绑定 Worker |
| --- | --- | --- | --- |
| 新建队列 | `pgqueue.OpenProducer` | `pghost.Start` | `pgqueue.OpenWorker` 和 `worker.Bind` |
| 已有 PostgreSQL 任务表 | 沿用业务写入 | `pghost.StartMapped` | `tableworker.BindWorker` |
| 自有任务系统 | 沿用原有入口 | `engine.Start` | 实现 [task.TaskSource](../task/source.go) |

## 准备 PostgreSQL

接入方选择数据库驱动并注入 `*sql.DB`。发布时显式执行 [pgstate.Migrate](../postgres/pgstate/store.go) 和 [pgqueue.Migrate](../postgres/pgqueue/open.go)，分别建立控制状态和任务记录，默认 schema 为 `spot_state`、`spot_queue`。两端可用不同连接池，必须指向同一任务库和队列范围。已有表与 SDK 任务记录要能在同一事务内更新。

**旧库升级**前先备份。跨越[控制状态迁移 003](../postgres/pgstate/migrations/003_incremental.sql) 时，先停用同一 schema 的所有旧控制器，释放控制租约或等其到期，新旧控制器不能混跑。任务库执行全部[队列迁移](../postgres/pgqueue/migrations)，包括 [009 结果过期](../postgres/pgqueue/migrations/009_result_expiry.sql)。大表先在副本评估锁和回填时间。

## 内置队列

1. 提交端和 Worker 共用 [task.Definition](../task/definition.go)，约定任务名、输入和输出版本，默认使用 JSON。用 `pgqueue.Scope` 读取实际范围，和池、队列名、任务类型组成 `task.Routing`。见[装配示例](../postgres/integration/fixture_test.go)。
2. 调度端在 [pghost.Config](../postgres/pghost/start.go) 中配置 `Engine.ControllerID`、`State`、`Queue` 和 `Pool`，启动后挂载控制接口。Worker 将 `OpenWorker` 返回值填入 `Bindings.Tasks`，处理器放入 `Bindings.Handlers`。
3. 从 `OpenProducer` 取得客户端。普通入队用 `Submit`。与业务写入一起提交时用 `SubmitTx` 借用同库事务，由调用方提交或回滚，提交成功后再 `Wait`。

下面的函数用已绑定的客户端提交[整数平方任务](./worker-deployment.md)，并等待终态。

```go
func submitSquare(ctx context.Context, client pgqueue.Producer[int, int]) (task.Status[int], error) {
    ref, err := client.Submit(ctx, task.Request[int]{DedupKey: "square-001", Input: 7})
    if err != nil {
        return task.Status[int]{}, err
    }
    return client.Wait(ctx, ref)
}
```

`DedupKey` 必填。去重期内，对同一池、同一任务名用原键和相同输入重投会返回原引用，输入不同会冲突。等待超时只结束等待，取消用 `Cancel`，最终状态用 `Query` 确认。仅当返回状态中的 `ResultState` 为 `task.ResultAvailable` 时读取 `Output`。

## 已有业务表

以[报表导出](../postgres/examples/embedded/mapping/queue.go)为例，业务仍向 `exports` 插入待处理行。两端通过 `pgqueue.SingleTable` 声明同一路由，共用以下[映射契约](../postgres/pgqueue/table.go)。

| 回调 | 业务代码负责什么 |
| --- | --- |
| `List` | 返回本池全部未终结任务的只读查询，至少投影非空文本 `task_id` 和 `version`。包含延迟、退避和已过期的候选，交给 SDK 筛选、排序和分页 |
| `Load` | 在传入的事务内锁定原行并核对版本。有效返回 `Loaded`，行已变化返回 `RowChanged`，永久无效返回 `InvalidRow` |
| `Finish` | 按任务 ID、原版本和状态条件写回 `TableResult.Outcome`。成功才使用输出。只有返回 `Written` 才保留回调写入，版本已变返回 `Superseded` |

[调度端](../postgres/examples/embedded/host/host.go)需要 `List` 和任务定义，投影非空 `deadline` 时还要提供 `Finish`，让没有在线 Worker 的池也能终结过期任务。[执行端](../postgres/examples/embedded/worker.go)需要三个回调和处理器。无效输入、过期任务可能直接进入 `Finish`，此时 `Execution` 为空。

`Load` 和 `Finish` 可能重试。只使用传入的 `*sql.Tx`，不要自行提交、上传文件或发送通知。文件按尝试隔离，只在事务中写入最终采用的引用。池级 `Retry.MaxAttempts` 包含首次执行，失租恢复不消耗业务失败次数。

### 切换和日常管理

- 先停止旧消费者并清空执行权，再用 `pgqueue.Preflight` 只读核对迁移和全部候选。普通待执行行由 `List` 发现。若要保留失败次数、退避或失败与取消状态，可用 [AdoptBatchTx](../postgres/pgqueue/operations.go) 同事务接管。
- 业务行显示 `pending` 时可能已被领取。补充当前页进度用 [TableManager.InspectMany](../postgres/pgqueue/manager.go)。按运行状态筛选时，先按队列范围、命名空间、池和任务 ID 左连接 [task_runtime](../postgres/pgqueue/migrations/006_runtime_expiry.sql)，再分页。
- 取消、重开或调整退避时，先调用 `CancelTx`、`RestartTx` 或 `RescheduleTx`，再在同一事务条件更新业务行。未命中时整体回滚。成功任务重新计算要换任务 ID。
- 默认保留严格校验。只有单路由、数据库保证候选唯一且字段合法、`Load` 只锁本任务、使用直连或会话级连接池时，才启用 `WithParallelClaims()`。`SingleRowFinish` 仅适合只更新本任务一行且无触发器和跨行约束的写回。

## 自有任务系统

`Claim` 和 `Commit` 要校验执行权，支持同一请求重复查证和未完成任务恢复。动态扩容还需提供需求采样。严格混合调度要在实际领取事务中执行 SDK 传入的 `Decide`，落实常驻预留。参见[调度能力](../task/scheduler.go)与[任务源测试](../task/tasktest/assert.go)。

## 验证

将 `YOMI_SPOT_TEST_DSN` 指向能创建 schema 的独立测试库。未设置时数据库用例会跳过。在仓库根目录验证[文件导出](../postgres/integration/embedded_test.go)、[混合调度和缩至零后重新启动](../postgres/integration/lifecycle_test.go)。

```sh
go test -count=1 -v -run 'TestEmbeddedExport|TestMixedLifecycle|TestWakeAfterZero' ./postgres/integration
```
