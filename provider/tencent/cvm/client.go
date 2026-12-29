package cvm

import (
	"context"
	"time"
)

// Client 是宿主选择注入已认证客户端时的窄接口，由 SDK 适配层对接腾讯云客户端。
// 每次查询只返回一页，由适配器汇总并判断完整性。
type Client interface {
	RunInstances(context.Context, RunRequest) (RunResponse, error)
	DescribeInstances(context.Context, DescribeRequest) (DescribeResponse, error)
	TerminateInstances(context.Context, TerminateRequest) (TerminateResponse, error)
}

// RunRequest 固定为单台一次性竞价实例。默认出价省略 MaxPrice。
// 启动数据只允许由 DeploymentID 生成。
type RunRequest struct {
	Region       string
	Zone         string
	InstanceType string
	Template     Template
	MaxPrice     *string
	ClientToken  string
	OwnerTags    map[string]string
	DeploymentID string
	DryRun       bool
}

// RunResponse 保留完整的返回标识集合，异常数量需要单独核实。
type RunResponse struct {
	RequestID   string
	InstanceIDs []string
}

// DescribeRequest 通过实例标识或归属标签查询，两者互斥。
type DescribeRequest struct {
	Region      string
	InstanceIDs []string
	OwnerTags   map[string]string
	Offset      int
	Limit       int
}

// DescribeResponse 包含当前页与平台报告的总量。
type DescribeResponse struct {
	RequestID string
	Total     int
	Instances []Instance
}

// Instance 是平台观测的最小事实集合，归属需由适配器与引擎核对。
type Instance struct {
	ID                                    string
	State                                 string
	ChargeType                            string // 仅 SPOTPAID 且标签完整时才可作为受管实例。
	LatestOperation, LatestOperationState string
	CreatedAt                             time.Time
	OwnerTags                             map[string]string
}

// TerminateRequest 只退还指定地域中已核实的单台实例。
type TerminateRequest struct {
	Region     string
	InstanceID string
}

// TerminateResponse 仅证明接口返回，实际释放须由后续观测确认。
type TerminateResponse struct {
	RequestID string
}

// APIError 提供分类所需的错误码和请求标识，原始错误不得透传给业务。
type APIError interface {
	error
	Code() string
	RequestID() string
}
