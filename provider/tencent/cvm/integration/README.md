# 腾讯云 CVM 单台联调

[第四阶段实施计划](../../../../docs/implementation-plan.md) · [腾讯云适配器](../../../../docs/providers/tencent-cloud.md) · [自动部署](../../../../docs/worker-deployment.md)

[测试宿主](./host_test.go)嵌入控制端，使用内存队列和状态库。任务是把整数 7 平方。Worker 走双向 TLS，通过认证后报告启动、注册、自检和心跳。控制端发放许可后才允许领取。验收要求结果恰好一份且为 49，Worker 已停领、排空，平台已确认释放，采购占位归零。

## 默认离线验证

在根目录运行，保留 `go.work`。

```sh
go run ./examples/mixed
go test -count=1 -v ./deploy ./worker/... ./integration ./provider/tencent/guest ./provider/tencent/cvm/...
```

- [本机生命周期](./lifecycle_test.go)向适配器注入模拟 CVM 客户端。创建请求触发安装，临时发布目录代替 COS，子进程代替镜像的服务管理。测试生成独立 CA、实例证书、签名清单和可执行制品，核实错误签名、同长度损坏制品无法安装，再以同一安装函数启动独立的 Go 测试进程。子进程调用与镜像相同的 [Worker 入口](./internal/smoke/worker.go)，元数据由本地测试实现提供。
- [官方 SDK 请求](../sdk_test.go)在 HTTP 传输层拦截请求。另有[故障用例](../../../../integration/deployment_test.go)覆盖启动超时、失败后阻止重复购买、抢占中断后常驻接手、收到释放证据前保留占位。离线测试中显式的 `TERMINATED` 是模拟客户端提供的终态。
- 测试不访问云账号，不验证私网、CAM、COS 挂载、镜像引导、平台实际退还结果或真实中断通知。

## 准备单台实机环境

**会产生费用。** 仅用于隔离测试账号和独占测试池 `yomi-smoke/one`。请先确定总预算并准备独立的云端费用告警和资源清查。测试进程限制单次创建 1 台、池上限 1 台、每小时 1 次采购。计数存在进程内，无法约束其他进程、强制退出后的残留或重新运行。`MaxPriceCNY` 约束每小时出价，磁盘、网络、存储和未及时回收的费用仍需单独核算。

### 镜像与发布物

用与镜像一致的目标架构构建。以下示例在仓库根目录使用 POSIX shell，产物写到外部目录。

```sh
out=$(mktemp -d)
export GOOS=linux GOARCH=amd64 CGO_ENABLED=0
go build -trimpath -o "$out/yomi-smoke-install" ./provider/tencent/cvm/integration/installer
go build -trimpath -o "$out/worker-bin" ./provider/tencent/cvm/integration/worker
wc -c < "$out/worker-bin"
sha256sum "$out/worker-bin"
```

1. 流水线将程序 `worker-bin` 放到私有发布目录。按下例填写 `square-v1.json`，用实际字节数和 SHA-256 十六进制摘要替换示例值。版本 ID 只能用于这次发布，不复用已发布的 ID。
2. 可直接用 [deploy.Publish](../../../../deploy/publish.go) 生成清单并上传三个文件。手动发布时对清单**原始字节**作 Ed25519 签名，`square-v1.sig` 保存 64 字节原始签名。镜像将 32 字节验签公钥以十六进制文本写入 `/etc/yomi-smoke/release.pub`。签名私钥保留在发布端。可参考[离线用例](./lifecycle_test.go)。
3. 镜像准备系统用户 `yomi-smoke` 和 root 管理的 `/opt/yomi-smoke`，安装 [yomi-smoke-install](./installer/main.go) 到 `/usr/local/libexec/`。使用实例角色在 `/mnt/yomi-releases` 只读挂载发布目录，包含程序、清单和签名。安装任务通过[用户数据](https://cloud.tencent.com/document/product/213/4934)取得发布 ID，验签并检查目标系统、架构、长度和摘要。这个示例只安装一个可执行文件，其他系统依赖须预装。
4. 配好下文的机器身份和网络，将 [yomi-smoke.service](./yomi-smoke.service) 装入镜像并启用。确保授予实例证书的宿主任务在启动 Worker 前完成。正常退出时不重启。

```json
{
  "Artifact": {
    "Build": {
      "DeploymentID": "square-v1", "Version": "1",
      "SHA256": "<64 位十六进制摘要>", "OS": "linux", "Arch": "amd64"
    },
    "ObjectKey": "worker-bin", "SizeBytes": 0,
    "Versions": {"Min": 1, "Max": 1},
    "Types": [{"Name": "square", "InputVersion": "1", "OutputVersion": "1"}]
  }
}
```

安装示例复用 [deploy.Install](../../../../deploy/install.go)。首次运行前保留受信的父目录 `/opt/yomi-smoke`，让安装器创建 `release` 子目录。服务从 `/opt/yomi-smoke/release/worker` 启动。重复启动会核对清单与制品，已有其他版本时拒绝覆盖。联调按每台新实例使用一个发布版本设计。

### 认证、网络与控制端

接入方提供能为**新实例**签发客户端证书的通道。测试 CA 必须将客户端证书的唯一 DNS SAN 绑定到已验证的实例 ID，例如 `ins-xxxxxxxx`。控制端证书须覆盖 Worker 使用的主机名或 IP。两端均使用 PEM 文件和 TLS 1.3。镜像不能预埋共享客户私钥。控制端的 `Host.CA` 信任测试客户端签发者，节点的 `CA` 信任控制端签发者。

[节点入口](./worker/main.go)读取 `/etc/yomi-smoke/worker.json`，样例如下。动态签发的密钥文件只允许相应用户读取。确认子网无需公网 IP 即可访问控制端、证书服务和制品，系统时钟已同步。

```json
{
  "Controller": "https://controller.internal:8443",
  "CA": "/etc/yomi-smoke/server-ca.pem",
  "Cert": "/run/yomi-smoke/node.pem",
  "Key": "/run/yomi-smoke/node.key"
}
```

[实机测试](./live_test.go)从 `YOMI_SPOT_CVM_TEST_CONFIG` 指定的本地 JSON 文件接收以下参数。`Deployment` 替换为发布流水线已验签的完整清单对象，`Host.Listen` 换为控制机可监听的私网地址。`AppID` 使用该测试账号数字形式的 APPID。账号、凭据、地域、可用区、子网、机型和镜像必须匹配。

```json
{
  "AppID": "<APPID>", "Region": "ap-shanghai", "MaxPriceCNY": "<每小时最高出价>",
  "Candidate": {
    "Key": "small", "Zone": "ap-shanghai-1", "MachineType": "<测试机型>",
    "OS": "linux", "Arch": "amd64", "Slots": 1
  },
  "Template": {
    "VPCID": "<vpc-id>", "SubnetID": "<subnet-id>", "ImageID": "<img-id>",
    "SecurityGroupIDs": ["<sg-id>"], "SystemDiskType": "CLOUD_SSD",
    "SystemDiskGiB": 50, "InstanceRole": "<实例角色名>"
  },
  "Deployment": {},
  "Host": {
    "Listen": "10.0.0.2:8443", "CA": "/run/smoke/client-ca.pem",
    "Cert": "/run/smoke/server.pem", "Key": "/run/smoke/server.key"
  }
}
```

### 显式执行与善后

通过本地密钥管理工具仅向控制端测试进程注入 `YOMI_SPOT_CVM_SECRET_ID` 和 `YOMI_SPOT_CVM_SECRET_KEY`。临时凭据还需 `YOMI_SPOT_CVM_TOKEN` 和 RFC3339 格式的 `YOMI_SPOT_CVM_EXPIRES_AT`，有效期至少剩 20 分钟。配置读取仅存在于测试宿主。不要把凭据放入代码、清单、命令行、启动数据或仓库。

以下命令会在检查测试池为空、[DryRun](https://cloud.tencent.com/document/api/213/15730) 通过后**真实购机**。仅在具备授权、预算和上述环境后单独执行，勿在普通 CI 中开启标志。

```sh
YOMI_SPOT_CVM_LIVE=one-paid-instance go test -v -count=1 -timeout=15m -run '^TestLiveSingleSpot$' ./provider/tencent/cvm/integration
```

验收等待至多 10 分钟，退出时另留最多 2 分钟按本次创建操作清查。已知实例还要核对实例 ID、计费方式和完整归属。回包丢失时按操作标签找回唯一匹配项。归属冲突、清单不完整或退还后只有缺失证据时测试失败，必须按日志中的操作 ID 和实例 ID 在平台核实。进程被强制结束时无法保证清理代码执行。再次运行前确认无残留。

实机记录应包含地域、版本、创建和退还请求 ID、实例 ID、各阶段耗时、任务结果、最终账单和空池核验。真实抢占单独记录元数据时间、停领时刻、在途任务归还或恢复结果。一次正常退还不能验证平台抢占。
