package deploy

import (
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// Artifact 是宿主从发布流程得到的不可变制品描述。对象键不含签名链接。
type Artifact struct {
	Build     protocol.Build
	ObjectKey string
	SizeBytes int64
	Versions  protocol.Versions
	Features  []string
	Types     []protocol.TaskType
}

// Deployment 指定一个池的发布目标。启动期限从创建开始，进程重启不重置。
type Deployment struct {
	Artifact               Artifact
	ReadyTimeout           time.Duration
	RequiredFeatures       []string
	MaxConsecutiveFailures int
	MaxUnavailableSlots    int
}

// Compatibility 是发布方在缩减处理能力前提交的限时证据，绑定实际队列和目标制品。
// Allowed 是已在所有提交入口生效的版本集合，不能从队列余量推断。
// 队列不能自行提供未终结版本时，宿主还须填写完整的 Unfinished。
// 两个集合 nil 表示缺失，非 nil 的空集合表示已核实为空。按两者并集核验制品。
type Compatibility struct {
	Queue        protocol.QueueRef
	DeploymentID string
	Allowed      []protocol.TaskType
	Unfinished   []protocol.TaskType
	CheckedAt    time.Time
	ValidUntil   time.Time
}

// Stage 由接入方安装流程按实际观测报告，未上报的阶段保持未知。
type Stage string

const (
	Downloading Stage = "downloading"
	Verifying   Stage = "verifying"
	Installing  Stage = "installing"
	Starting    Stage = "starting"
)

// Report 提供 Worker 注册之前的部署进度，不包含安装命令和原始错误。
type Report struct {
	Instance     protocol.InstanceID
	DeploymentID string
	Stage        Stage
	ObservedAt   time.Time
	FailureCode  string
}
