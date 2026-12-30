package engine

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/planner"
	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func setupScale() (PoolConfig, []ProviderBinding, planner.Input, state.Snapshot) {
	now := time.Unix(1700000000, 0)
	q := protocol.QueueRef{Pool: protocol.Pool{Namespace: "test", Name: "p"}, Scope: "scope"}
	r := protocol.Route{Queue: "q", Type: protocol.TaskType{Name: "job", InputVersion: "1", OutputVersion: "1"}}
	pool := PoolConfig{Routing: task.Routing{Queue: q, Routes: []protocol.Route{r}}, Spot: &SpotConfig{Scaling: ScalingPolicy{MaxSpotNodes: 5}}}
	providers := []ProviderBinding{{Profile: provider.Profile{Scope: provider.Scope{Provider: "fake", Account: "a", Region: "cn"}, Candidates: []provider.Candidate{
		{Key: "A", Slots: 2, Zone: "az1", MachineType: "m", Bid: provider.Bid{Mode: provider.PlatformDefault}},
	}}}}
	in := planner.Input{Complete: true, At: now, Demand: task.Demand{Queue: q, SampleID: "s", SampledAt: now, ValidUntil: now.Add(time.Hour),
		Groups: []task.GroupDemand{{Route: r, Ready: 9}}, Included: task.UsageBySession{}}}
	return pool, providers, in, state.Snapshot{Pool: q.Pool, QueueScope: q.Scope}
}

func addReady(in *planner.Input, src protocol.Source) {
	id := protocol.Session{Worker: protocol.WorkerID{Pool: in.Demand.Queue.Pool, Source: src, ID: "m"}, Scope: in.Demand.Queue.Scope, BootID: "boot", ID: "s", Generation: 1}
	in.Workers = append(in.Workers, planner.Member{IdleVerified: true, DrainEligible: true, Admission: session.Admission{Session: id, Effective: protocol.Capacity{Slots: 2, Routes: []protocol.Route{in.Demand.Groups[0].Route}}}})
	in.Demand.Included[id] = []protocol.RouteUsage{}
}

func advance(in *planner.Input, by time.Duration) {
	in.At = in.At.Add(by)
	in.Demand.SampledAt = in.At
}

func TestRejectedPurchaseBackoff(t *testing.T) {
	p, b, in, st := setupScale()
	alternate := b[0].Profile.Candidates[0]
	alternate.Key, alternate.Zone, alternate.Priority = "B", "az2", 1
	b[0].Profile.Candidates = append(b[0].Profile.Candidates, alternate)
	st.Nodes = []state.Node{{Owner: provider.Owner{NodeID: "node", CreateOperationID: "create"}, Scope: b[0].Profile.Scope, CandidateKey: "A", Phase: state.Ended}}
	st.Operations = []state.Operation{{ID: "create", NodeID: "node", Kind: state.Create, Status: provider.Rejected, Failure: provider.NoCapacity, RetryAt: in.At.Add(time.Minute)}}
	d, _, err := planScaling(p, b, in, st)
	if err != nil || len(d.Create) == 0 || d.Create[0].CandidateKey != "B" {
		t.Fatal(d, err)
	}
	st.Operations[0].Failure = provider.AccessDenied
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 0 {
		t.Fatal(d, err)
	}
	advance(&in, time.Minute)
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) == 0 || d.Create[0].CandidateKey != "A" {
		t.Fatal(d, err)
	}
}

func TestScalingBudget(t *testing.T) {
	p, b, in, st := setupScale()
	in.Pending = []planner.Pending{{NodeID: "unknown"}}
	st.Nodes = []state.Node{{Owner: provider.Owner{NodeID: "unknown"}, Phase: state.Creating}, {Owner: provider.Owner{NodeID: "leaving"}, Phase: state.Terminating}}
	d, _, err := planScaling(p, b, in, st)
	if err != nil || d.MissingSlots != 9 || len(d.Create) != 3 || !slices.Contains(d.Blockers, "create_budget") {
		t.Fatal(d, err)
	}
	p.Spot.Scaling.Limits = ScalingLimits{MaxCreatePerStep: 2, MaxPurchasesPerHour: 2}
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 2 {
		t.Fatal(d, err)
	}
	st.Purchases = []state.Purchase{{OperationID: "a", At: in.At}, {OperationID: "a", At: in.At}, {OperationID: "b", At: in.At.Add(-time.Hour)}}
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 1 {
		t.Fatal(d, err)
	}
	p.Spot.Scaling.Windows.ScaleOutCooldown = time.Minute
	st.Scaling.LastScaleOutAt = in.At.Add(-time.Second)
	if d, _, err = planScaling(p, b, in, st); err != nil || len(d.Create) != 0 {
		t.Fatal(d, err)
	}
}

func TestConfirmSamplesAndUrgent(t *testing.T) {
	p, b, in, st := setupScale()
	addReady(&in, protocol.Resident)
	p.Spot.Scaling.Windows = ScalingWindows{ScaleOutWindow: 10 * time.Second, RequiredSamples: 2}
	d, h, err := planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 0 || h.DeficitSamples != 1 || d.SpotQuota != 7 {
		t.Fatal(d, h, err)
	}
	st.Scaling = h
	d, h, err = planScaling(p, b, in, st)
	if err != nil || h.DeficitSamples != 1 || len(d.Create) != 0 {
		t.Fatal("duplicate sample", d, h)
	}
	advance(&in, 9*time.Second)
	d, h, err = planScaling(p, b, in, st)
	if err != nil || h.DeficitSamples != 2 || len(d.Create) != 0 {
		t.Fatal(d, h, err)
	}
	st.Scaling = h
	advance(&in, time.Second)
	d, h, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 4 {
		t.Fatal(d, h, err)
	}
	in.Complete = false
	d, h, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 0 || h.DeficitSamples != 0 {
		t.Fatal(d, h, err)
	}
	st.Scaling = h
	in.Complete = true
	advance(&in, time.Second)
	p.Spot.Scaling.BacklogPerSlot = 4
	p.Spot.Scaling.MaxQueueWait = time.Minute
	in.Demand.Groups[0].OldestReadyAt = in.At.Add(-time.Minute)
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 4 || d.SpotQuota != 7 {
		t.Fatal(d, err)
	}
}

func TestDrainAndIdleWindows(t *testing.T) {
	p, b, in, st := setupScale()
	addReady(&in, protocol.Spot)
	in.Demand.Groups[0].Ready = 0
	d, h, err := planScaling(p, b, in, st)
	if err != nil || len(d.Drain) != 0 || h.SurplusSamples != 1 {
		t.Fatal(d, h, err)
	}
	st.Scaling = h
	advance(&in, 30*time.Second)
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Drain) != 1 {
		t.Fatal(d, err)
	}
	w := &in.Workers[0]
	w.Admission.ClaimsStopped, w.Admission.Drained = true, true
	w.RecycleEligible = true
	w.IdleSince = in.At
	st.Nodes = []state.Node{{Owner: provider.Owner{NodeID: "m"}, CreatedAt: in.At.Add(-time.Minute)}}
	advance(&in, time.Minute)
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Recycle) > 0 {
		t.Fatal("minimum uptime", d, err)
	}
	advance(&in, time.Minute)
	d, _, err = planScaling(p, b, in, st)
	if err != nil || len(d.Recycle) != 1 {
		t.Fatal(d, err)
	}
	w.IdleSince = in.At
	if d, _, err = planScaling(p, b, in, st); err != nil || len(d.Recycle) > 0 {
		t.Fatal("idle", d, err)
	}
}

func TestInvalidPolicyAndCandidates(t *testing.T) {
	for _, mutate := range []func(*PoolConfig, *ProviderBinding){
		func(p *PoolConfig, _ *ProviderBinding) { p.Spot.Scaling.MinSpotNodes = 6 },
		func(p *PoolConfig, _ *ProviderBinding) { p.Spot.Scaling.MinSlots = -1 },
		func(p *PoolConfig, _ *ProviderBinding) { p.Spot.Scaling.Windows.IdleTimeout = -time.Second },
		func(p *PoolConfig, _ *ProviderBinding) { p.Spot.Scaling.Limits.MaxPurchasesPerHour = -1 },
		func(_ *PoolConfig, b *ProviderBinding) { b.Profile.Candidates[0].Slots = 0 },
		func(_ *PoolConfig, b *ProviderBinding) {
			b.Profile.Candidates = append(b.Profile.Candidates, b.Profile.Candidates[0])
		},
		func(_ *PoolConfig, b *ProviderBinding) { b.Workloads = map[string]CandidateWorkload{"other": {}} },
		func(p *PoolConfig, _ *ProviderBinding) { p.Spot.Deployment.Artifact.Build.Arch = "unknown" },
		func(_ *PoolConfig, b *ProviderBinding) { b.Profile.Scope.Account = "" },
	} {
		p, b, in, st := setupScale()
		mutate(&p, &b[0])
		d, _, err := planScaling(p, b, in, st)
		var configErr ConfigError
		if !errors.As(err, &configErr) || configErr.Field() == "" || len(d.Create) > 0 {
			t.Fatal(d, err)
		}
	}
}

func TestFixedDemandAndWorkload(t *testing.T) {
	p, b, in, st := setupScale()
	n := 3
	p.Spot.FixedDemandSlots = &n
	in.Demand.Groups = nil
	b[0].Workloads = map[string]CandidateWorkload{"A": {Routes: p.Routing.Routes}}
	d, _, err := planScaling(p, b, in, st)
	if err != nil || len(d.Create) != 2 || d.SpotQuota != n {
		t.Fatal(d, err)
	}
	p.Routing.Routes = append(p.Routing.Routes, protocol.Route{Queue: "else", Type: p.Routing.Routes[0].Type})
	if _, _, err := planScaling(p, b, in, st); err == nil {
		t.Fatal("heterogeneous pool accepted fixed demand")
	}
}

func TestBidAndBindingExpiry(t *testing.T) {
	p, b, in, st := setupScale()
	for _, price := range []string{"", "0", "-1", "NaN", "1.3.5"} {
		b[0].Profile.Candidates[0].Bid = provider.Bid{Mode: provider.PriceCeiling, Currency: "CNY", MaxPrice: price}
		if _, _, err := planScaling(p, b, in, st); err == nil {
			t.Fatal("invalid bid", price)
		}
	}
	b[0].Profile.Candidates[0].Bid.MaxPrice = "0.20"
	b[0].ValidUntil = in.At
	d, _, err := planScaling(p, b, in, st)
	if err != nil || len(d.Create) > 0 || !slices.Contains(d.Blockers, "no_compatible_candidate") {
		t.Fatal(d, err)
	}
}

func TestRecoveryGrantBudget(t *testing.T) {
	r := protocol.Route{Queue: "q"}
	routeLimits := []protocol.RouteUsage{{Route: r, Slots: 8}}
	g := task.Grant{Session: protocol.Session{Worker: protocol.WorkerID{Source: protocol.Spot}}, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Routes: []protocol.Route{r}, Slots: 2}, Quota: 2, RouteQuotas: []protocol.RouteUsage{{Route: r, Slots: 2}}}}
	for _, tc := range []struct{ missing, want int }{{0, 2}, {3, 5}, {7, 8}} {
		a := task.Allocation{SpotQuota: 8, RouteQuotas: routeLimits, Grants: []task.Grant{g}}
		boundGrants(&a, tc.missing)
		if a.SpotQuota != tc.want || a.RouteQuotas[0].Slots != tc.want || routeLimits[0].Slots != 8 || a.Grants[0].Allowance.Quota != 2 {
			t.Fatal(tc, a)
		}
	}
}

func TestStableGrantBudgetAndInventory(t *testing.T) {
	r := protocol.Route{Queue: "q"}
	demand := []protocol.RouteUsage{{Route: r, Slots: 10000}}
	g := task.Grant{Session: protocol.Session{Worker: protocol.WorkerID{Source: protocol.Spot}}, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Routes: []protocol.Route{r}, Slots: 2}, Quota: 2, RouteQuotas: []protocol.RouteUsage{{Route: r, Slots: 2}}}}
	a := task.Allocation{SpotQuota: 10000, RouteQuotas: demand, Grants: []task.Grant{g}}
	boundGrants(&a, 0)
	if a.SpotQuota != 2 || a.RouteQuotas[0].Slots != 2 || demand[0].Slots != 10000 {
		t.Fatal(a, demand)
	}
	a.SpotQuota = 1
	a.RouteQuotas[0].Slots = 1
	boundGrants(&a, 0)
	if a.SpotQuota != 1 {
		t.Fatal("raised ceiling")
	}
	now := time.Now()
	p := pool{config: PoolConfig{Spot: &SpotConfig{Scaling: ScalingPolicy{MaxSpotNodes: 3, Limits: ScalingLimits{MaxPurchasesPerHour: 2}}}}, snapshot: state.Snapshot{
		Nodes:         []state.Node{{Phase: state.Creating}, {Phase: state.Terminating}, {Phase: state.Ended}},
		Purchases:     []state.Purchase{{OperationID: "recent", At: now}, {OperationID: "recent", At: now}, {OperationID: "old", At: now.Add(-time.Hour)}},
		Notifications: []state.Notification{{}, {DeliveredAt: now}},
	}}
	v := p.view().Capacity
	if v.UnconfirmedCreates != 1 || v.TerminationsPending != 1 || v.AllocatedSpotNodes != 2 || v.PurchasesLastHour != 1 || v.MaxPurchasesPerHour != 2 || v.RecoveryPending != 1 {
		t.Fatal(v)
	}
}

func TestGrantRenewalKeepsSafetyMargin(t *testing.T) {
	now := time.Now()
	p := pool{policy: Timing{ReconcileInterval: time.Second, PermitDuration: 15 * time.Second, HeartbeatTimeout: 20 * time.Second}, lease: state.Lease{ExpiresAt: now.Add(time.Minute)}}
	m := member{intent: protocol.Run, maximum: protocol.Capacity{Slots: 1}, capacity: protocol.Capacity{Slots: 1}, heartbeatInterval: time.Second}
	m.ID.Worker.Source = protocol.Resident
	m.ReceivedAt = now
	m.Latest = &protocol.Heartbeat{Phase: protocol.Ready}
	m.Issued = p.desired(&m, planner.Decision{})
	if m.Issued.Permit == nil {
		t.Fatal("no initial permit")
	}
	m.Issued.Permit.ExpiresAt = now.Add(6 * time.Second)
	if c := p.desired(&m, planner.Decision{}); c.Version != m.Issued.Version {
		t.Fatal("unnecessary refresh")
	}
	m.heartbeatInterval = 5 * time.Second
	if c := p.desired(&m, planner.Decision{}); c.Version == m.Issued.Version {
		t.Fatal("delayed slow heartbeat")
	}
	m.heartbeatInterval = time.Second
	m.capacity.Slots = 2
	if c := p.desired(&m, planner.Decision{}); c.Version == m.Issued.Version || c.Permit.Quota != 2 {
		t.Fatal("deferred change")
	}
}
