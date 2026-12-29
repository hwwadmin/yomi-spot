package cvm

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
)

type fake struct {
	calls      []RunRequest
	launch     func(RunRequest) (RunResponse, error)
	describe   func(DescribeRequest) (DescribeResponse, error)
	terminated []TerminateRequest
}

func (f *fake) RunInstances(ctx context.Context, r RunRequest) (RunResponse, error) {
	f.calls = append(f.calls, r)
	if _, ok := ctx.Deadline(); !ok {
		panic("missing timeout")
	}
	if f.launch != nil {
		return f.launch(r)
	}
	if r.DryRun {
		return RunResponse{RequestID: "check"}, nil
	}
	return RunResponse{RequestID: "launch", InstanceIDs: []string{"ins-1"}}, nil
}
func (f *fake) DescribeInstances(_ context.Context, r DescribeRequest) (DescribeResponse, error) {
	return f.describe(r)
}
func (f *fake) TerminateInstances(_ context.Context, r TerminateRequest) (TerminateResponse, error) {
	f.terminated = append(f.terminated, r)
	return TerminateResponse{RequestID: "terminate"}, nil
}

var scope = provider.Scope{Provider: Name, Account: "12345", Region: "ap-shanghai"}
var own = provider.Owner{Pool: protocol.Pool{Namespace: "example", Name: "batch"}, NodeID: "node", CreateOperationID: "create"}

func request() provider.CreateRequest {
	return provider.CreateRequest{Scope: scope, Owner: own, IdempotencyKey: "token", DeploymentID: "rev-1", Candidate: provider.Candidate{Key: "small", Zone: "ap-shanghai-1", MachineType: "S5.MEDIUM2", Slots: 1, Bid: provider.Bid{Mode: provider.PlatformDefault}}}
}
func config(c Client) Config {
	return Config{Client: c, Templates: map[string]Template{"small": {VPCID: "vpc-1", SubnetID: "subnet-1", ImageID: "img-1", SecurityGroupIDs: []string{"sg-1"}, SystemDiskType: "CLOUD_SSD", SystemDiskGiB: 50, InstanceRole: "downloader"}},
		Requests: RequestPolicy{MaxBackoff: time.Millisecond, Limits: map[string]RateLimit{run: {500, 500}, describe: {500, 500}, terminate: {500, 500}}}}
}
func setup(t *testing.T) (*Adapter, *fake) {
	t.Helper()
	f := &fake{}
	c := config(f)
	a, err := New(scope, c)
	if err != nil {
		t.Fatal(err)
	}
	c.Templates["small"].SecurityGroupIDs[0] = "mutated"
	return a, f
}

func TestCreateAndDryRun(t *testing.T) {
	a, f := setup(t)
	r := request()
	checked, err := a.Check(t.Context(), r)
	if err != nil || checked.Status != provider.Confirmed || !f.calls[0].DryRun {
		t.Fatal(checked, err)
	}
	for _, ceiling := range []bool{false, true} {
		if ceiling {
			r.Candidate.Bid = provider.Bid{Mode: provider.PriceCeiling, MaxPrice: "0.20", Currency: "CNY"}
		}
		result, err := a.Create(t.Context(), r)
		if err != nil || result.Status != provider.Accepted || *result.Instance != a.id("ins-1") {
			t.Fatal(result, err)
		}
		sent := f.calls[len(f.calls)-1]
		req := runParams(sent)
		if *req.InstanceCount != 1 || *req.InstanceChargeType != "SPOTPAID" || *req.DryRun || *req.ClientToken != r.IdempotencyKey || *req.InternetAccessible.PublicIpAssigned ||
			*req.SecurityGroupIds[0] != "sg-1" || *req.VirtualPrivateCloud.SubnetId != "subnet-1" || *req.CamRoleName != "downloader" || *req.SystemDisk.DiskSize != 50 || *req.Placement.Zone != r.Candidate.Zone || *req.TagSpecification[0].ResourceType != "instance" || !maps.Equal(sent.OwnerTags, ownerTags(own)) {
			t.Fatal("unexpected CVM parameters")
		}
		raw, err := base64.StdEncoding.DecodeString(*req.UserData)
		if err != nil || string(raw) != r.DeploymentID {
			t.Fatal("unexpected user data")
		}
		if ceiling {
			m := req.InstanceMarketOptions
			if *m.MarketType != "spot" || *m.SpotOptions.SpotInstanceType != "one-time" || *m.SpotOptions.MaxPrice != "0.20" {
				t.Fatal("wrong spot options")
			}
		} else if req.InstanceMarketOptions != nil {
			t.Fatal("default price overridden")
		}
	}
}
func TestInvalidAndUncertainRequests(t *testing.T) {
	a, f := setup(t)
	for _, mutate := range []func(*provider.CreateRequest){
		func(r *provider.CreateRequest) { r.DeploymentID = "https://private" },
		func(r *provider.CreateRequest) { r.IdempotencyKey = strings.Repeat("a", 65) },
		func(r *provider.CreateRequest) {
			r.Candidate.Bid = provider.Bid{Mode: provider.PriceCeiling, MaxPrice: "0", Currency: "CNY"}
		},
		func(r *provider.CreateRequest) { r.Scope.Account = "other" },
		func(r *provider.CreateRequest) { r.Candidate.Zone = "ap-other-1" },
	} {
		r := request()
		mutate(&r)
		if res, err := a.Create(t.Context(), r); err == nil || res.Status != provider.Rejected {
			t.Fatal(res, err)
		}
	}
	if len(f.calls) != 0 {
		t.Fatal("invalid request reached platform")
	}
	for _, ids := range [][]string{nil, {"ins-1", "ins-2"}, {"bad"}} {
		f.launch = func(RunRequest) (RunResponse, error) { return RunResponse{InstanceIDs: ids}, nil }
		if res, err := a.Create(t.Context(), request()); err == nil || res.Status != provider.Uncertain || res.Instance != nil {
			t.Fatal(res, err)
		}
	}
	f.launch = func(RunRequest) (RunResponse, error) { return RunResponse{}, errors.New("sensitive") }
	if res, err := a.Create(t.Context(), request()); err == nil || strings.Contains(err.Error(), "sensitive") || res.Status != provider.Uncertain || len(f.calls) != 4 {
		t.Fatal("unsafe retry or message")
	}
	f.launch = func(r RunRequest) (RunResponse, error) {
		if len(f.calls) == 5 {
			return RunResponse{}, apiError{"RequestLimitExceeded", "limit"}
		}
		return RunResponse{InstanceIDs: []string{"ins-1"}}, nil
	}
	if _, err := a.Create(t.Context(), request()); err != nil || len(f.calls) != 6 || f.calls[4].ClientToken != f.calls[5].ClientToken {
		t.Fatal(err)
	}
	for code, kind := range map[string]provider.FailureKind{"AuthFailure.UnauthorizedOperation": provider.AccessDenied, "ResourcesSoldOut.SpecifiedInstanceType": provider.NoCapacity, "InvalidAccount.InsufficientBalance": provider.BillingDenied, "LimitExceeded": provider.QuotaExceeded, "InvalidParameterValue": provider.InvalidParameters} {
		res := classify(apiError{code, "id"})
		if res.Status != provider.Rejected || res.Failure != kind || res.RequestID != "id" {
			t.Fatal(code, res)
		}
	}
}
func TestCredentials(t *testing.T) {
	c := config(nil)
	if _, err := New(scope, c); err == nil {
		t.Fatal("implicit credentials")
	}
	c.Credentials = &Credentials{SecretID: "marker", SecretKey: "marker", Token: "marker", ExpiresAt: time.Now().Add(time.Hour)}
	if _, err := New(scope, c); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(c)
	if strings.Contains(string(data), "marker") {
		t.Fatal("leaked")
	}
	c.Client = &fake{}
	if _, err := New(scope, c); err == nil {
		t.Fatal("ambiguous client")
	}
	c.Client = nil
	c.Credentials.ExpiresAt = time.Now().Add(-time.Minute)
	if _, err := New(scope, c); err == nil {
		t.Fatal("expired credentials")
	}
}
func TestInventoryAndOwnership(t *testing.T) {
	a, f := setup(t)
	var ids []protocol.InstanceID
	for i := range 202 {
		ids = append(ids, a.id(fmt.Sprintf("ins-%d", i)))
	}
	var batches []int
	f.describe = func(r DescribeRequest) (DescribeResponse, error) {
		if len(r.OwnerTags) > 0 || r.Limit != 100 {
			t.Fatal(r)
		}
		batches = append(batches, len(r.InstanceIDs))
		p := DescribeResponse{Total: len(r.InstanceIDs)}
		for _, id := range r.InstanceIDs {
			p.Instances = append(p.Instances, Instance{ID: id, ChargeType: "SPOTPAID", OwnerTags: ownerTags(own), State: "RUNNING"})
		}
		return p, nil
	}
	inv, err := a.Observe(t.Context(), ids)
	if err != nil || !inv.Complete || len(inv.Instances) != 202 || !slices.Equal(batches, []int{100, 100, 2}) {
		t.Fatal(batches, err)
	}
	r := provider.TerminateRequest{Owner: own, Instance: ids[0], OperationID: "release"}
	if res, err := a.Terminate(t.Context(), r); err != nil || res.Status != provider.Accepted || len(f.terminated) != 1 {
		t.Fatal(res, err)
	}
	for _, mutate := range []func(*Instance){
		func(x *Instance) { x.OwnerTags["yomi-create"] = "other" },
		func(x *Instance) { x.OwnerTags = nil },
		func(x *Instance) { x.ChargeType = "POSTPAID_BY_HOUR" },
		func(x *Instance) { x.ID = "ins-foreign" },
	} {
		f.describe = func(DescribeRequest) (DescribeResponse, error) {
			x := Instance{ID: r.Instance.ID, State: "RUNNING", ChargeType: "SPOTPAID", OwnerTags: ownerTags(own)}
			mutate(&x)
			return DescribeResponse{Total: 1, Instances: []Instance{x}}, nil
		}
		if _, err = a.Terminate(t.Context(), r); err == nil || len(f.terminated) != 1 {
			t.Fatal("unverified release")
		}
	}
	f.describe = func(DescribeRequest) (DescribeResponse, error) { return DescribeResponse{}, nil }
	inv, err = a.Observe(t.Context(), ids[:1])
	if err == nil || inv.Complete {
		t.Fatal("absence interpreted as release")
	}
}
func TestDiscoveryPages(t *testing.T) {
	a, f := setup(t)
	for _, mode := range []string{"full", "missing", "stale", "duplicate", "wrong-tag"} {
		f.describe = func(r DescribeRequest) (DescribeResponse, error) {
			if len(r.InstanceIDs) > 0 || r.OwnerTags["yomi-create"] != "create" {
				t.Fatal(r)
			}
			page := DescribeResponse{Total: 2}
			id := fmt.Sprintf("ins-%d", r.Offset)
			tags := ownerTags(own)
			if r.Offset > 0 {
				switch mode {
				case "missing":
					return page, nil
				case "stale":
					page.Total = 1
				case "duplicate":
					id = "ins-0"
				case "wrong-tag":
					tags["yomi-pool"] = "other"
				}
			}
			page.Instances = []Instance{{ID: id, ChargeType: "SPOTPAID", State: "RUNNING", OwnerTags: tags}}
			return page, nil
		}
		inv, err := a.Discover(t.Context(), provider.Filter{Scope: scope, Pool: own.Pool, CreateOperationID: "create"})
		if (err == nil) != (mode == "full") || inv.Complete != (mode == "full") {
			t.Fatal(mode, err)
		}
	}
}

func TestPoolPreflightBeforePurchase(t *testing.T) {
	a, api := setup(t)
	req := request()
	if err := a.ValidateLaunch(own.Pool, req.DeploymentID); err != nil {
		t.Fatal(err)
	}
	if a.ValidateLaunch(protocol.Pool{Namespace: "x", Name: "../bad"}, "v1") == nil {
		t.Fatal("unsafe tag")
	}
	zero := 0
	cfg := engine.PoolConfig{Routing: task.Routing{Queue: protocol.QueueRef{Pool: own.Pool, Scope: "test"}, Routes: []protocol.Route{{Queue: "q", Type: protocol.TaskType{Name: "job", InputVersion: "1", OutputVersion: "1"}}}}, Spot: &engine.SpotConfig{FixedDemandSlots: &zero, Scaling: engine.ScalingPolicy{MaxSpotNodes: 1}}}
	deps := engine.PoolDependencies{Providers: []engine.ProviderBinding{{Provider: a, Profile: provider.Profile{Scope: scope, Candidates: []provider.Candidate{req.Candidate}}}}}
	if engine.ValidatePool(engine.Config{ControllerID: "test"}, cfg, deps) == nil || len(api.calls) != 0 {
		t.Fatal("invalid launch reached cloud")
	}
}

func TestBindMachines(t *testing.T) {
	c := config(&fake{})
	m := Machine{Candidate: request().Candidate, Template: c.Templates["small"]}
	if _, err := Bind(scope, c, m); err == nil {
		t.Fatal("duplicate configuration accepted")
	}
	c.Templates = nil
	if _, err := Bind(scope, c, m, m); err == nil {
		t.Fatal("duplicate key accepted")
	}
	b, err := Bind(scope, c, m)
	if err != nil || b.Profile.Scope != scope || len(b.Profile.Candidates) != 1 || b.Provider == nil {
		t.Fatal(b.Profile, err)
	}
	m.Template.SecurityGroupIDs[0] = "other"
	if b.Provider.(*Adapter).templates["small"].SecurityGroupIDs[0] != "sg-1" {
		t.Fatal("template not copied")
	}
}
