package cvm

import (
	"context"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
)

const pageSize = 100

func observedState(i Instance) provider.InstanceState {
	switch i.State {
	case "RUNNING":
		return provider.Running
	case "PENDING", "STARTING", "REBOOTING":
		return provider.Provisioning
	case "STOPPED", "STOPPING":
		return provider.Stopped
	case "TERMINATED":
		return provider.Released
	case "SHUTDOWN", "TERMINATING":
		return provider.Terminating
	}
	// 不能用旧操作覆盖未识别的实例状态（尤其是 LAUNCH_FAILED）。
	if i.State == "" && i.LatestOperation == terminate && i.LatestOperationState == "SUCCESS" {
		return provider.Released
	}
	return provider.InstanceUnknown
}

func owner(i Instance) *provider.Owner {
	m := i.OwnerTags
	o := provider.Owner{Pool: protocol.Pool{Namespace: m["yomi-namespace"], Name: m["yomi-pool"]}, NodeID: m["yomi-node"], CreateOperationID: m["yomi-create"]}
	if i.ChargeType != "SPOTPAID" || m["yomi-managed"] != "spot" || !validOwner(o) {
		return nil
	}
	return &o
}

func (a *Adapter) Observe(ctx context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	var inv provider.Inventory
	if len(ids) == 0 {
		return inv, errConfig
	}
	seen := map[string]bool{}
	var keys []string
	for _, id := range ids {
		if id != a.id(id.ID) || !instancePattern.MatchString(id.ID) || seen[id.ID] {
			return inv, errOwnership
		}
		seen[id.ID] = true
		keys = append(keys, id.ID)
	}
	for batch := range slices.Chunk(keys, pageSize) {
		if err := a.pages(ctx, &inv, DescribeRequest{InstanceIDs: batch}); err != nil {
			return inv, err
		}
	}
	inv.Complete, inv.ObservedAt = true, time.Now()
	return inv, nil
}

func (a *Adapter) Discover(ctx context.Context, f provider.Filter) (provider.Inventory, error) {
	var inv provider.Inventory
	if f.Scope != a.scope || !deploy.ValidID(f.Pool.Namespace) || !deploy.ValidID(f.Pool.Name) {
		return inv, errConfig
	}
	tags := poolTags(f.Pool)
	if f.CreateOperationID != "" {
		if !deploy.ValidID(f.CreateOperationID) {
			return inv, errConfig
		}
		tags["yomi-create"] = f.CreateOperationID
	}
	if err := a.pages(ctx, &inv, DescribeRequest{OwnerTags: tags}); err != nil {
		return inv, err
	}
	inv.Complete, inv.ObservedAt = true, time.Now()
	return inv, nil
}

func (a *Adapter) pages(ctx context.Context, inv *provider.Inventory, r DescribeRequest) error {
	r.Region, r.Limit = a.scope.Region, pageSize
	seen := map[string]bool{}
	total := -1
	for {
		var page DescribeResponse
		result, err := a.call(ctx, describe, func(call context.Context) error {
			var err error
			page, err = a.client.DescribeInstances(call, r)
			return err
		})
		if err != nil {
			if result.RequestID != "" {
				inv.RequestIDs = append(inv.RequestIDs, result.RequestID)
			}
			return err
		}
		if page.RequestID != "" {
			inv.RequestIDs = append(inv.RequestIDs, page.RequestID)
		}
		if total == -1 {
			total = page.Total
		}
		if total < 0 || total != page.Total || len(r.InstanceIDs) > 0 && total != len(r.InstanceIDs) || len(page.Instances) > r.Limit || r.Offset+len(page.Instances) > total {
			return errAPI
		}
		for _, i := range page.Instances {
			if !instancePattern.MatchString(i.ID) || seen[i.ID] || len(r.InstanceIDs) > 0 && !slices.Contains(r.InstanceIDs, i.ID) {
				return errAPI
			}
			seen[i.ID] = true
			for k, v := range r.OwnerTags {
				if i.OwnerTags[k] != v {
					return errOwnership
				}
			}
			obs := provider.Observation{Instance: a.id(i.ID), Owner: owner(i), State: observedState(i), CreatedAt: i.CreatedAt}
			if len(r.OwnerTags) > 0 && obs.Owner == nil {
				return errOwnership
			}
			inv.Instances = append(inv.Instances, obs)
		}
		r.Offset += len(page.Instances)
		if r.Offset == total {
			return nil
		}
		if len(page.Instances) == 0 {
			return errAPI
		}
	}
}

// Terminate 在退还之前重新核对计费类型、完整归属标签和实例身份。接口回执不代表已释放。
func (a *Adapter) Terminate(ctx context.Context, r provider.TerminateRequest) (provider.Result, error) {
	if !validOwner(r.Owner) || !deploy.ValidID(r.OperationID) {
		return provider.Result{Status: provider.Rejected}, errOwnership
	}
	inv, err := a.Observe(ctx, []protocol.InstanceID{r.Instance})
	if err != nil || !inv.Complete || len(inv.Instances) != 1 {
		return provider.Result{Status: provider.Uncertain}, errOwnership
	}
	obs := inv.Instances[0]
	if obs.Owner == nil || *obs.Owner != r.Owner {
		return provider.Result{Status: provider.Rejected}, errOwnership
	}
	switch obs.State {
	case provider.Released:
		return provider.Result{Status: provider.Confirmed}, nil
	case provider.Terminating:
		return provider.Result{Status: provider.Accepted}, nil
	case provider.Running, provider.Stopped:
	default:
		return provider.Result{Status: provider.Uncertain}, errAPI
	}
	var reply TerminateResponse
	result, err := a.call(ctx, terminate, func(call context.Context) error {
		var err error
		reply, err = a.client.TerminateInstances(call, TerminateRequest{Region: a.scope.Region, InstanceID: r.Instance.ID})
		return err
	})
	if err != nil {
		return result, err
	}
	return provider.Result{Status: provider.Accepted, RequestID: reply.RequestID}, nil
}
