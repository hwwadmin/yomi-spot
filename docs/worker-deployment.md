# Worker 开发与部署

[返回首页](../README.md) · [架构与调度](./architecture.md) · [任务源接入](./task-sources.md)

## 写一个处理器

Worker 是独立运行的业务程序。以[最小示例](../examples/minimal/main.go)为例，提交端和 Worker 共享 `square` 定义，Worker 将它与业务函数绑定。

```go
square := task.Definition[int, int]{
    Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"},
}
handler := worker.Bind(square, func(ctx context.Context, n int) (int, error) {
    return n * n, ctx.Err()
})
```

长任务要响应 `ctx.Done()`。可用 [worker.ExecutionFrom](../worker/handler.go) 获取本次尝试的 ID、工作目录和进度上报方法。`TryReport` 失败时，以 `ctx.Err()` 判断是否取消。用 `Timeout` 限制执行时间，`Classify` 区分可重试错误和永久错误。

[报表导出示例](../examples/artifacts/export.go)启用 `NeedsWorkDir`，每次执行先在独立目录生成文件，再移到输出目录。示例使用 `os.Rename`，两个目录须在同一文件系统。结果使用方要能访问已提交的文件，未被引用的文件由业务清理。

## 启动和停止

1. 用 [controlhttp.NewClient](../controlhttp/http.go) 连接调度端的 HTTPS 地址。将认证客户端、任务源和本机配置交给 [worker.Bindings](../worker/config.go)。内置队列把上面的 `handler` 放入 `Handlers`。已有表用 [tableworker.BindWorker](../postgres/pgqueue/tableworker/open.go) 同时绑定映射与业务函数，无需再设置 `Handlers`。
2. 常驻机器设置 `Source: protocol.Resident` 和已登记的 `ResidentID`，认证身份须匹配登记的 `Principal`。竞价机器设置 `Source: protocol.Spot`、实际 `Build` 和提供实例身份的 `Guest`。
3. 调用 `worker.RunManaged(ctx, bindings, grace)`，传入正的停机宽限时间。需要主动停机时，保留 `worker.New()` 返回的实例，运行 `Run`，由宿主调用 [Shutdown](../worker/worker.go) 停领并等待在手任务完成。即使超时，也要等 `Run` 返回再关连接。

[完整 Worker 入口](../postgres/examples/embedded/worker.go)展示了两种启动方式。并发数由 `Config.Tuning.Slots` 设置，默认 1。给每个进程设置数据库连接上限时，计入新旧机器同时在线的峰值，为控制端和续租留出余量。

## 让竞价机器自动启动

只用常驻机器时，直接部署业务程序即可。启用竞价时，接入方还需准备镜像、发布存储和机器身份认证。

| 环节 | 接入方需要做什么 |
| --- | --- |
| 发布 | 按镜像系统和架构编译 Worker。每次分配新的 `DeploymentID`，用 [deploy.Publish](../deploy/publish.go) 签名并上传程序、签名和清单。将成功返回的部署信息填入 `Pool.Spot.Deployment` |
| 镜像 | 预装业务依赖、验签公钥和引导程序。用 [deploy.Bootstrap](../deploy/bootstrap.go) 按部署 ID 获取清单，验签并核对程序后启动。按版本隔离安装目录，由宿主防止重复启动 |
| 注册 | 通过已验证的实例身份认证，注册并自检。引擎核对实例归属和部署版本，发放许可后 Worker 才能领取任务 |

Linux 镜像参考[引导入口](../examples/bootstrap/launch_linux.go)和 [systemd 单元](../examples/bootstrap/worker.service)。签名私钥留在发布端，云管理凭据留在调度端，实例启动数据只传部署 ID。

## 腾讯云 CVM

调度端用 [cvm.Bind](../provider/tencent/cvm/binding.go) 绑定账号、地域和候选机型。每个 `Machine` 配对一份 `Candidate` 和 [Template](../provider/tencent/cvm/config.go)，指定可用区、槽位、出价、镜像、子网和安全组。将返回值加入 `pghost.Config.Providers`，配置 `MaxSpotNodes`。不同机型支持不同任务时，按候选键补齐 `Workloads`。

节点端用 [guest.New](../provider/tencent/guest/metadata.go) 读取实例身份和观察抢占通知。遇到 `worker.ErrInterrupted` 时应退出并停止自动重启。没有收到预告也可能丢失实例，业务要能重新执行。

先用[单台联调说明](../provider/tencent/cvm/integration/README.md)中的离线测试验证安装、注册和回收。实机测试会创建付费资源。
