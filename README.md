# yomi-spot

**yomi-spot 是一个 Go SDK，帮你根据排队的任务量，自动增减执行任务的云服务器。**

比如做视频转码，平时用自己的机器就够了。高峰期视频越积越多，yomi-spot 可以临时向腾讯云申请竞价实例来帮忙。高峰过后，临时机器停止接新任务，做完手上的活再释放。

竞价实例通常比按量付费的机器便宜，但云平台可能提前收回它们。因此，这种方式适合能中断、能重试的批处理任务。

## 它运行在哪里

你把 SDK 用在两个地方，无需单独部署一套调度服务。

- **常驻服务里嵌入调度引擎**，看有多少任务在等、哪些机器有空，决定何时加机器、何时回收。
- **执行机器上运行 Worker**。Worker 是你编译的 Go 程序。你写转码、导出等业务函数，SDK 负责注册、心跳、领取任务和提交结果。

可以只用自己的机器，也可以只用竞价实例，或两者混用。混用时，能做这项工作的常驻 Worker 优先。即使所有执行机器都缩到零，调度引擎也要保持运行，才能在新任务到来时启动机器。

## 在本地试一下

准备 Go 1.26 或更高版本，在仓库根目录运行。两个示例都用内存队列，无需数据库或云账号。

```sh
go run ./examples/minimal
go run ./examples/mixed
```

| 示例 | 发生了什么 | 预期输出 |
| --- | --- | --- |
| [minimal](./examples/minimal/main.go) | 常驻 Worker 计算 7 的平方 | `49` |
| [mixed](./examples/mixed/main.go) | 常驻 Worker 忙时，模拟竞价机器接走第二份任务，完成后被释放 | `resident 2² = 4, spot 7² = 49, spot released` |

## 怎么接入自己的业务

项目按需引入[核心模块](./go.mod) `github.com/hwwadmin/yomi-spot` 及其 [PostgreSQL](./postgres/go.mod)、[腾讯云 CVM](./provider/tencent/cvm/go.mod) 适配模块。

1. **定义任务。** 约定任务名、输入和输出版本，写一个接收上下文和输入、返回结果或错误的 Go 函数。两种机器共用同一套业务代码。
2. **选择任务来源。** 新业务可以用内置 PostgreSQL 队列。已有 PostgreSQL 任务表可以保留原来的写入方式，补上查询候选、读取输入、写回结果三个回调。
3. **启动调度端和 Worker。** 给常驻服务配置资源池、数据库和认证方式。可以先用一台常驻机器跑通任务。需要自动扩容时，再准备云镜像、发布 Worker 程序并设置购机上限。

以[报表导出](./postgres/integration/embedded_test.go)为例，业务系统往 `exports` 表写一行，Worker 生成文件，成功后把目录写回原行。可以依次看[表映射](./postgres/examples/embedded/mapping/queue.go)、[调度端](./postgres/examples/embedded/host/host.go)和 [Worker](./postgres/examples/embedded/worker.go)。

## 技术文档

- [架构与调度](./docs/architecture.md) · 常驻优先、扩缩容、故障恢复和日常管理
- [任务源接入](./docs/task-sources.md) · PostgreSQL 迁移、提交任务、接入已有表和结果写回
- [Worker 开发与部署](./docs/worker-deployment.md) · 处理器、进程启停、发布和腾讯云 CVM 接入

## 开源声明

本项目采用 [Apache License 2.0](./LICENSE) 开源。

Copyright 2026 zwei
