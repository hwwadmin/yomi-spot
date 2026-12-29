package integration

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm"
	"github.com/hwwadmin/yomi-spot/provider/tencent/cvm/integration/internal/smoke"
	"github.com/hwwadmin/yomi-spot/state"
)

// 显式确认、独立测试账号、单台限价。环境变量仅由测试宿主读取。
func TestLiveSingleSpot(t *testing.T) {
	if testing.Short() || os.Getenv("YOMI_SPOT_CVM_LIVE") != "one-paid-instance" {
		t.Skip("paid CVM test disabled")
	}
	if deadline, ok := t.Deadline(); ok && time.Until(deadline) < 14*time.Minute {
		t.Fatal("use -timeout=15m or longer to leave time for cleanup")
	}
	data, err := os.ReadFile(os.Getenv("YOMI_SPOT_CVM_TEST_CONFIG"))
	must(t, err)
	var c struct {
		AppID, Region, MaxPriceCNY string
		Candidate                  provider.Candidate
		Template                   cvm.Template
		Deployment                 deploy.Deployment
		Host                       hostTLS
	}
	if json.Unmarshal(data, &c) != nil || c.MaxPriceCNY == "" || c.Candidate.OS != "linux" || c.Candidate.Arch == "" || c.Candidate.Slots != 1 {
		t.Fatal("invalid single-instance test configuration")
	}
	must(t, c.Deployment.Validate(protocol.Versions{Min: 1, Max: 1}, []protocol.Route{smoke.Route}))
	if c.Deployment.Artifact.Build.OS != c.Candidate.OS || c.Deployment.Artifact.Build.Arch != c.Candidate.Arch {
		t.Fatal("incompatible image")
	}
	c.Candidate.Bid = provider.Bid{Mode: provider.PriceCeiling, MaxPrice: c.MaxPriceCNY, Currency: "CNY"}
	creds := &cvm.Credentials{SecretID: os.Getenv("YOMI_SPOT_CVM_SECRET_ID"), SecretKey: os.Getenv("YOMI_SPOT_CVM_SECRET_KEY"), Token: os.Getenv("YOMI_SPOT_CVM_TOKEN")}
	if creds.Token != "" {
		creds.ExpiresAt, err = time.Parse(time.RFC3339, os.Getenv("YOMI_SPOT_CVM_EXPIRES_AT"))
		if err != nil || time.Until(creds.ExpiresAt) < 20*time.Minute {
			t.Fatal("insufficient test credential lifetime")
		}
	}
	scope := provider.Scope{Provider: cvm.Name, Region: c.Region, Account: c.AppID}
	a, err := cvm.New(scope, cvm.Config{Credentials: creds, Templates: map[string]cvm.Template{c.Candidate.Key: c.Template}})
	must(t, err)
	h := newHost(scope)
	startHost(t, c.Host, h)
	// 前次未清理的同池资源会阻止本次创建。
	inv, err := a.Discover(t.Context(), provider.Filter{Scope: scope, Pool: smoke.Pool})
	must(t, err)
	if !inv.Complete || len(inv.Instances) != 0 {
		t.Fatal("test pool is not verified empty")
	}
	dry, err := a.Check(t.Context(), provider.CreateRequest{Owner: provider.Owner{Pool: smoke.Pool, NodeID: protocol.NewID(), CreateOperationID: protocol.NewID()}, Scope: scope, IdempotencyKey: protocol.NewID(), Candidate: c.Candidate, DeploymentID: c.Deployment.Artifact.Build.DeploymentID})
	must(t, err)
	if dry.Status != provider.Confirmed || dry.Instance != nil {
		t.Fatal("dry run unconfirmed")
	}
	t.Logf("dry run request=%s", dry.RequestID)
	exercise(t, h, a, c.Candidate, c.Deployment, true)
}

// 退出时独立对账。仅退还本次登记且唯一匹配的实例，结果未知必须报错。
func cleanup(t *testing.T, a *cvm.Adapter, snap state.Snapshot, interval time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*interval)
	defer cancel()
	for _, n := range snap.Nodes {
		filter := provider.Filter{Scope: n.Scope, Pool: n.Owner.Pool, CreateOperationID: n.Owner.CreateOperationID}
		sent := false
		for _, op := range snap.Operations {
			if op.Kind == state.Terminate && op.NodeID == n.Owner.NodeID && op.Status != provider.Rejected {
				sent = true
			}
		}
		confirmed := n.Phase == state.Ended
		for {
			inv, err := a.Discover(ctx, filter)
			if err == nil && inv.Complete {
				if len(inv.Instances) > 1 {
					t.Errorf("ambiguous inventory for operation %s", n.Owner.CreateOperationID)
					return
				}
				if len(inv.Instances) == 0 && confirmed {
					break
				}
				if len(inv.Instances) == 1 {
					x := inv.Instances[0]
					if x.Owner == nil || *x.Owner != n.Owner || n.Instance != nil && x.Instance != *n.Instance {
						t.Errorf("cleanup ownership mismatch operation=%s", n.Owner.CreateOperationID)
						return
					}
					if x.State == provider.Released {
						// 独立核实释放证据。查询不到实例时保留未决状态。
						single, err := a.Observe(ctx, []protocol.InstanceID{x.Instance})
						if err == nil && single.Complete && len(single.Instances) == 1 {
							current := single.Instances[0]
							if current.Owner == nil || *current.Owner != n.Owner || current.Instance != x.Instance {
								t.Error("instance ownership changed during cleanup")
								return
							}
							if current.State == provider.Released {
								break
							}
						}
					} else if !sent && !confirmed && (x.State == provider.Running || x.State == provider.Stopped) {
						// Terminate 内部再次按 ID 核对归属和计费模式。
						res, err := a.Terminate(ctx, provider.TerminateRequest{Owner: n.Owner, Instance: x.Instance, OperationID: protocol.NewID()})
						t.Logf("cleanup instance=%s request=%s status=%s err=%v", x.Instance.ID, res.RequestID, res.Status, err)
						sent = res.Status != provider.Rejected || res.Failure != provider.RateLimited
						confirmed = res.Status == provider.Confirmed
					}
				}
			}
			select {
			case <-ctx.Done():
				t.Errorf("release not verified, inspect operation=%s instance=%v", n.Owner.CreateOperationID, n.Instance)
				return
			case <-time.After(interval):
			}
		}
	}
}
