# 腾讯云 CVM 单台联调

[返回 Worker 部署指南](../../../../docs/worker-deployment.md)

## 本地验证

在仓库根目录运行[离线用例](./lifecycle_test.go)。模拟云平台创建实例，独立 Worker 进程通过双向 TLS 接单，计算 7 的平方。[测试宿主](./host_test.go)检查只提交一份结果 `49`，随后停领、排空并确认释放。此命令不访问云账号。

```sh
go test -count=1 -v -run '^TestOfflineSingleSpot$' ./provider/tencent/cvm/integration
```

## 实机准备

**实机测试会产生费用。** 使用隔离账号和独占池 `yomi-smoke/one`，先设置预算告警。测试进程限制池内一台、每小时采购一次，重启后计数重置。`MaxPriceCNY` 只限制实例出价，另需核对磁盘、网络和存储费用。

### 镜像与程序

在仓库根目录使用 POSIX shell 构建。示例镜像为 Linux amd64。

```sh
out=$(mktemp -d)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$out/yomi-smoke-install" ./provider/tencent/cvm/integration/installer
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -o "$out/worker-bin" ./provider/tencent/cvm/integration/worker
```

1. 参考[离线用例](./lifecycle_test.go)，用 [deploy.Publish](../../../../deploy/publish.go) 和 Ed25519 签名器发布 `worker-bin`。每次使用新部署 ID，任务类型取 [smoke.Def.Type](./internal/smoke/install.go)，协议版本 `Min` 和 `Max` 均为 1。保留返回的完整 `Deployment`。
2. 镜像创建 `yomi-smoke` 用户和由 root 管理的 `/opt/yomi-smoke`。将[安装器](./installer/main.go)放入 `/usr/local/libexec/`，将验签公钥按十六进制文本写入 `/etc/yomi-smoke/release.pub`。使用实例角色把程序、清单和签名所在目录只读挂载到 `/mnt/yomi-releases`。
3. 启用 [yomi-smoke.service](./yomi-smoke.service)。确保实例启动时能访问控制端和证书服务，并在 Worker 启动前取得本机证书。安装器从实例元数据读取部署 ID，验签后将程序安装到 `/opt/yomi-smoke/release/worker`。

### 认证与配置

两端使用 TLS 1.3 和 PEM 文件。客户端证书唯一的 DNS SAN 必须是经核实的实例 ID，例如 `ins-xxxxxxxx`。按实例签发，私钥不写入镜像。控制端证书应覆盖 Worker 访问的主机名或 IP。

[Worker](./worker/main.go) 从 `/etc/yomi-smoke/worker.json` 读取连接信息，`CA` 用于验证服务端。

```json
{
  "Controller": "https://controller.internal:8443",
  "CA": "/etc/yomi-smoke/server-ca.pem",
  "Cert": "/run/yomi-smoke/node.pem",
  "Key": "/run/yomi-smoke/node.key"
}
```

控制端将 `YOMI_SPOT_CVM_TEST_CONFIG` 指向以下格式的本地文件。替换占位值和示例网络参数，`Deployment` 填入发布返回的完整对象。`Host.CA` 用于验证客户端。

```json
{
  "AppID": "<数字账号 ID>", "Region": "ap-shanghai", "MaxPriceCNY": "<每小时最高出价>",
  "Candidate": {
    "Key": "small", "Zone": "ap-shanghai-1", "MachineType": "<机型>",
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

只向控制端测试进程注入 `YOMI_SPOT_CVM_SECRET_ID` 和 `YOMI_SPOT_CVM_SECRET_KEY`。临时凭据另需 `YOMI_SPOT_CVM_TOKEN` 和 RFC3339 格式的 `YOMI_SPOT_CVM_EXPIRES_AT`，剩余有效期至少 20 分钟。

## 付费执行与清理

[实机用例](./live_test.go)确认空池且预检通过后会**真实购机**。仅在已获授权且预算明确时单独运行，避免在常规 CI 启用。

```sh
YOMI_SPOT_CVM_LIVE=one-paid-instance go test -v -count=1 -timeout=15m -run '^TestLiveSingleSpot$' ./provider/tencent/cvm/integration
```

测试最多等待 10 分钟，另留最多 2 分钟清理。结束后按日志中的操作 ID 和实例 ID 核对归属、释放状态及账单。强制退出可能跳过清理，查询不到实例也不足以确认释放。再次运行前确认没有残留资源。正常退机无法验证真实抢占。
