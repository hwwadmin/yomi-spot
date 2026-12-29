package cvm

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common"
	tcerr "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common/errors"
	"github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common/profile"
	api "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/cvm/v20170312"
)

// 只使用显式传入的认证材料，不启用 SDK 的跨地域切换、自动重发或调试输出。
type sdkClient struct{ client *api.Client }

func newSDK(region string, c Credentials) (Client, error) {
	cred := common.NewTokenCredential(c.SecretID, c.SecretKey, c.Token)
	client, err := api.NewClient(cred, region, profile.NewClientProfile())
	if err != nil {
		return nil, errConfig
	}
	return &sdkClient{client}, nil
}

func value(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

type apiError struct{ code, id string }

func (e apiError) Error() string     { return "CVM API request failed" }
func (e apiError) Code() string      { return e.code }
func (e apiError) RequestID() string { return e.id }
func sdkError(err error) error {
	var e *tcerr.TencentCloudSDKError
	if errors.As(err, &e) {
		return apiError{e.GetCode(), e.GetRequestId()}
	}
	return errAPI
}

func runParams(r RunRequest) *api.RunInstancesRequest {
	t := r.Template
	req := api.NewRunInstancesRequest()
	req.InstanceCount = common.Int64Ptr(1)
	req.InstanceChargeType = common.StringPtr("SPOTPAID")
	req.Placement = &api.Placement{Zone: &r.Zone}
	req.InstanceType = &r.InstanceType
	req.ImageId = &t.ImageID
	req.VirtualPrivateCloud = &api.VirtualPrivateCloud{VpcId: &t.VPCID, SubnetId: &t.SubnetID}
	req.InternetAccessible = &api.InternetAccessible{PublicIpAssigned: common.BoolPtr(false), InternetMaxBandwidthOut: common.Int64Ptr(0)}
	req.SecurityGroupIds = common.StringPtrs(t.SecurityGroupIDs)
	req.SystemDisk = &api.SystemDisk{DiskType: &t.SystemDiskType, DiskSize: common.Int64Ptr(int64(t.SystemDiskGiB))}
	req.CamRoleName = &t.InstanceRole
	req.UserData = common.StringPtr(base64.StdEncoding.EncodeToString([]byte(r.DeploymentID)))
	req.ClientToken = &r.ClientToken
	req.DryRun = &r.DryRun
	tags := &api.TagSpecification{ResourceType: common.StringPtr("instance")}
	for _, key := range slices.Sorted(maps.Keys(r.OwnerTags)) {
		tags.Tags = append(tags.Tags, &api.Tag{Key: common.StringPtr(key), Value: common.StringPtr(r.OwnerTags[key])})
	}
	req.TagSpecification = []*api.TagSpecification{tags}
	if r.MaxPrice != nil {
		req.InstanceMarketOptions = &api.InstanceMarketOptionsRequest{MarketType: common.StringPtr("spot"), SpotOptions: &api.SpotMarketOptions{MaxPrice: r.MaxPrice, SpotInstanceType: common.StringPtr("one-time")}}
	}
	return req
}

func (c *sdkClient) RunInstances(ctx context.Context, r RunRequest) (RunResponse, error) {
	res, err := c.client.RunInstancesWithContext(ctx, runParams(r))
	if err != nil {
		return RunResponse{}, sdkError(err)
	}
	if res == nil || res.Response == nil {
		return RunResponse{}, errAPI
	}
	out := RunResponse{RequestID: value(res.Response.RequestId)}
	for _, id := range res.Response.InstanceIdSet {
		out.InstanceIDs = append(out.InstanceIDs, value(id))
	}
	return out, nil
}

func (c *sdkClient) DescribeInstances(ctx context.Context, r DescribeRequest) (DescribeResponse, error) {
	req := api.NewDescribeInstancesRequest()
	req.Offset = common.Int64Ptr(int64(r.Offset))
	req.Limit = common.Int64Ptr(int64(r.Limit))
	if len(r.InstanceIDs) > 0 {
		req.InstanceIds = common.StringPtrs(r.InstanceIDs)
	}
	for _, k := range slices.Sorted(maps.Keys(r.OwnerTags)) {
		req.Filters = append(req.Filters, &api.Filter{Name: common.StringPtr("tag:" + k), Values: []*string{common.StringPtr(r.OwnerTags[k])}})
	}
	res, err := c.client.DescribeInstancesWithContext(ctx, req)
	if err != nil {
		return DescribeResponse{}, sdkError(err)
	}
	if res == nil || res.Response == nil || res.Response.TotalCount == nil {
		return DescribeResponse{}, errAPI
	}
	out := DescribeResponse{RequestID: value(res.Response.RequestId), Total: int(*res.Response.TotalCount)}
	for _, x := range res.Response.InstanceSet {
		if x == nil {
			return DescribeResponse{}, errAPI
		}
		i := Instance{ID: value(x.InstanceId), State: value(x.InstanceState), ChargeType: value(x.InstanceChargeType), LatestOperation: value(x.LatestOperation), LatestOperationState: value(x.LatestOperationState), OwnerTags: map[string]string{}}
		i.CreatedAt, _ = time.Parse(time.RFC3339, value(x.CreatedTime))
		for _, tag := range x.Tags {
			if tag == nil || tag.Key == nil || tag.Value == nil {
				return DescribeResponse{}, errAPI
			}
			if _, ok := i.OwnerTags[*tag.Key]; ok {
				return DescribeResponse{}, errAPI
			}
			i.OwnerTags[*tag.Key] = *tag.Value
		}
		out.Instances = append(out.Instances, i)
	}
	return out, nil
}

func (c *sdkClient) TerminateInstances(ctx context.Context, r TerminateRequest) (TerminateResponse, error) {
	req := api.NewTerminateInstancesRequest()
	req.InstanceIds = []*string{&r.InstanceID}
	res, err := c.client.TerminateInstancesWithContext(ctx, req)
	if err != nil {
		return TerminateResponse{}, sdkError(err)
	}
	if res == nil || res.Response == nil {
		return TerminateResponse{}, errAPI
	}
	return TerminateResponse{RequestID: value(res.Response.RequestId)}, nil
}
