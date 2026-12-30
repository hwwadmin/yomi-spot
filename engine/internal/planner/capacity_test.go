package planner

import (
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/task"
)

var now = time.Unix(1700000000, 0).UTC()
var queue = protocol.QueueRef{Scope: "main", Pool: protocol.Pool{Namespace: "test", Name: "pool"}}
var a = protocol.Route{Queue: "q", Type: protocol.TaskType{Name: "a", InputVersion: "1", OutputVersion: "1"}}
var b = protocol.Route{Queue: "q", Type: protocol.TaskType{Name: "b", InputVersion: "1", OutputVersion: "1"}}

func input(ready int64) Input {
	return Input{At: now, Complete: true, CreateBudget: 10, DrainBudget: 10,
		Demand: task.Demand{SampleID: "sample", Queue: queue, SampledAt: now, ValidUntil: now.Add(time.Minute),
			Groups: []task.GroupDemand{{Route: a, Ready: ready}}, Included: task.UsageBySession{}},
		Candidates: []Candidate{{Spec: provider.Candidate{Key: "A", Slots: 2}, Routes: []protocol.Route{a}}},
	}
}

func add(in *Input, source protocol.Source, name string, slots, busy int) protocol.Session {
	id := protocol.Session{Scope: queue.Scope, Worker: protocol.WorkerID{Pool: queue.Pool, Source: source, ID: name}, BootID: "boot", Generation: 1, ID: name}
	in.Workers = append(in.Workers, Member{Admission: session.Admission{Session: id, Effective: protocol.Capacity{Slots: slots, Routes: []protocol.Route{a}}}, DrainEligible: true, IdleVerified: busy == 0})
	in.Demand.Included[id] = []usage{}
	if busy > 0 {
		in.Demand.Included[id] = []usage{{Route: a, Slots: busy}}
		in.Demand.Groups[0].InFlight += int64(busy)
	}
	return id
}

func TestRecoveryUnassignedSlots(t *testing.T) {
	in := input(100)
	add(&in, protocol.Resident, "steady", 2, 1)
	add(&in, protocol.Spot, "known", 3, 2)
	in.Demand.Groups[0].InFlight += 7
	d := Default{}.Plan(in)
	if d.UnassignedSlots != 7 || d.FinishingSlots != 0 {
		t.Fatal("miscounted old occupancy", d)
	}
	in.Demand.Groups[0].InFlight -= 7
	if got := (Default{}).Plan(in); got.UnassignedSlots != 0 || !reflect.DeepEqual(d.Quotas, got.Quotas) {
		t.Fatal(got)
	}
	in.Demand.Groups = append(in.Demand.Groups, task.GroupDemand{Route: b, InFlight: 3})
	if got := (Default{}).Plan(in); got.UnassignedSlots != 0 {
		t.Fatal("combined different routes", got)
	}
}

func TestSpotQuotaAcrossHeartbeatSkew(t *testing.T) {
	in := input(50)
	add(&in, protocol.Resident, "resident", 1, 0)
	x := add(&in, protocol.Spot, "x", 2, 0)
	y := add(&in, protocol.Spot, "y", 1, 0)
	p := Default{}
	fresh := p.Plan(in)
	// 数据库采样已不含刚提交的任务，前一拍心跳仍有占用。
	in.Workers[1].IdleVerified = false
	in.Workers[1].LocalUsage = []usage{{Route: a, Slots: 1}}
	d := p.Plan(in)
	if d.SpotQuota != 49 || d.Quotas[x].Total != 2 || d.Quotas[y].Total != 1 || !reflect.DeepEqual(d.Quotas, fresh.Quotas) || d.MissingSlots < fresh.MissingSlots {
		t.Fatal("transient revocation or hidden demand", d)
	}
	// 业务对这一类型有并发限制时，不能把所有物理槽都变成许可。
	in.Workers[1].Admission.Effective.TypeLimits = []protocol.TypeLimit{{Type: a.Type, MaxSlots: 1}}
	if d = p.Plan(in); d.Quotas[x].Total > 1 {
		t.Fatal("type limit exceeded", d)
	}
	in.Workers[1].Admission.Effective.TypeLimits = nil
	in.DrainBudget = 0
	in.Demand.Groups[0].Ready = 2
	if d = p.Plan(in); d.SpotQuota != 1 || d.Quotas[x].Total+d.Quotas[y].Total != 1 {
		t.Fatal("resident slot not reserved", d)
	}
	in.Demand.Groups[0].Ready = 1
	if d = p.Plan(in); d.SpotQuota != 0 || d.Quotas[x].Total+d.Quotas[y].Total != 0 {
		t.Fatal("retained spot grant without surplus", d)
	}
}

func TestColdAndPending(t *testing.T) {
	p := Default{}
	in := input(5)
	d := p.Plan(in)
	if d.SpotQuota != 5 || d.MissingSlots != 5 || len(d.Create) != 3 || d.SampleID != "sample" {
		t.Fatal(d)
	}
	in = input(3)
	add(&in, protocol.Resident, "r", 2, 2)
	d = p.Plan(in)
	if d.SpotQuota != 3 || len(d.Create) != 2 {
		t.Fatal(d)
	}
	cap := protocol.Capacity{Slots: 2, Routes: []protocol.Route{a}}
	in.Pending = []Pending{{NodeID: "x", Capacity: &cap}, {NodeID: "y", Capacity: &cap}}
	d = p.Plan(in)
	if d.MissingSlots != 0 || d.SpotQuota != 3 || len(d.Create) != 0 {
		t.Fatal(d)
	}
	in.Pending[0].Capacity = nil
	d = p.Plan(in)
	if d.MissingSlots != 1 || len(d.Create) != 1 {
		t.Fatal(d)
	}
}

func TestResidentFailover(t *testing.T) {
	in := input(2)
	r := add(&in, protocol.Resident, "r", 2, 0)
	p := Default{}
	if d := p.Plan(in); len(d.Create) != 0 || d.SpotQuota != 0 {
		t.Fatal(d)
	}
	delete(in.Demand.Included, r)
	in.Workers = nil
	if d := p.Plan(in); len(d.Create) != 1 || d.MissingSlots != 2 {
		t.Fatal(d)
	}
}

func TestDrainConfirmationReboundAndRecycle(t *testing.T) {
	in := input(0)
	add(&in, protocol.Resident, "r", 2, 2)
	s := add(&in, protocol.Spot, "s", 2, 1)
	p := Default{}
	d := p.Plan(in)
	if d.FinishingSlots != 0 || d.SpotQuota != 1 || !slices.Equal(d.Drain, []protocol.Session{s}) || d.Quotas[s].Total != 0 {
		t.Fatal(d)
	}
	w := &in.Workers[1]
	if w.Admission.ClaimsStopped {
		t.Fatal("input mutated")
	}
	w.Admission.ClaimsStopped = true
	w.Admission.CanResume = true
	d = p.Plan(in)
	if d.FinishingSlots != 1 || d.SpotQuota != 0 || len(d.Create)+len(d.Resume)+len(d.Recycle) != 0 {
		t.Fatal(d)
	}
	in.Demand.Groups[0].InFlight--
	in.Demand.Included[s] = []usage{}
	w.RecycleEligible = true
	w.LocalUsage = []usage{{Route: a, Slots: 1}}
	if d = p.Plan(in); len(d.Recycle) != 0 || d.FinishingSlots != 0 {
		t.Fatal("unresolved commit", d)
	}
	w.Admission.Drained = true
	w.LocalUsage = nil
	w.IdleVerified = true
	if d = p.Plan(in); !slices.Equal(d.Recycle, []protocol.Session{s}) {
		t.Fatal(d)
	}
	in.Demand.Groups[0].Ready = 2
	d = p.Plan(in)
	if !slices.Equal(d.Resume, []protocol.Session{s}) || len(d.Create)+len(d.Recycle) != 0 {
		t.Fatal(d)
	}
	w.Admission.CanResume = false
	if d = p.Plan(in); len(d.Create) != 1 || len(d.Resume) != 0 {
		t.Fatal(d)
	}
}

func TestMixedQuotaAndTrial(t *testing.T) {
	in := input(1)
	add(&in, protocol.Resident, "r", 4, 4)
	x := add(&in, protocol.Spot, "x", 4, 1)
	y := add(&in, protocol.Spot, "y", 4, 1)
	d := Default{}.Plan(in)
	if d.SpotQuota != 3 || !slices.Equal(d.Drain, []protocol.Session{y}) || d.Quotas[x].Total != 2 || d.Quotas[y].Total != 0 {
		t.Fatal(d)
	}
	in.MinSpotNodes = 2
	d = Default{}.Plan(in)
	if len(d.Drain) != 0 || d.Quotas[y].Total != 1 || d.Quotas[x].Total != 2 {
		t.Fatal(d)
	}
	in = input(1)
	add(&in, protocol.Resident, "r", 4, 2)
	add(&in, protocol.Spot, "x", 4, 2)
	add(&in, protocol.Spot, "y", 4, 1)
	d = Default{}.Plan(in)
	if d.SpotQuota != 2 || len(d.Drain) != 2 || d.FinishingSlots != 0 {
		t.Fatal(d)
	}
}

func TestDrainReassignsReadyWork(t *testing.T) {
	in := input(1)
	small := add(&in, protocol.Spot, "small", 1, 0)
	large := add(&in, protocol.Spot, "large", 2, 0)
	in.Workers[1].Admission.Effective.Routes = []protocol.Route{a, b}
	in.Demand.Groups = append(in.Demand.Groups, task.GroupDemand{Route: b, Ready: 1})
	d := Default{}.Plan(in)
	if !slices.Equal(d.Drain, []protocol.Session{small}) || d.Quotas[large].Total != 2 || len(d.Quotas[large].ByRoute) != 2 {
		t.Fatal("remaining worker must cover both routes", d)
	}
}

func TestHeterogeneousAndMinimum(t *testing.T) {
	in := input(0)
	add(&in, protocol.Resident, "r", 4, 0)
	in.Demand.Groups = append(in.Demand.Groups, task.GroupDemand{Route: b, Ready: 2})
	d := Default{}.Plan(in)
	if d.SpotQuota != 2 || d.MissingSlots != 2 || len(d.Create) != 0 || !slices.Contains(d.Blockers, "no_compatible_candidate") {
		t.Fatal(d)
	}
	in.Candidates = append(in.Candidates, Candidate{Spec: provider.Candidate{Key: "B", Slots: 2, Priority: 1}, Routes: []protocol.Route{b}})
	d = Default{}.Plan(in)
	if len(d.Create) != 1 || d.Create[0].CandidateKey != "B" || !reflect.DeepEqual(d.MissingByRoute, []usage{{Route: b, Slots: 2}}) {
		t.Fatal(d)
	}
	s := add(&in, protocol.Spot, "s", 2, 0)
	in.Workers[1].Admission.Effective.Routes = []protocol.Route{a, b}
	in.Pending = []Pending{{NodeID: "new", Capacity: &in.Workers[1].Admission.Effective}}
	d = Default{}.Plan(in)
	if len(d.Drain) != 0 || d.Quotas[s].Total != 2 || !reflect.DeepEqual(d.Quotas[s].ByRoute, []usage{{Route: b, Slots: 2}}) {
		t.Fatal(d)
	}
	in = input(0)
	in.MinSlots = 5
	in.MinSpotNodes = 2
	d = Default{}.Plan(in)
	if d.SpotQuota != 0 || d.TargetSlots != 5 || d.MissingSlots != 5 || len(d.Create) != 3 || len(d.MissingByRoute) != 0 {
		t.Fatal(d)
	}
	in.CreateBudget = 1
	d = Default{}.Plan(in)
	if len(d.Create) != 1 || !slices.Contains(d.Blockers, "create_budget") {
		t.Fatal(d)
	}
}

func TestSampleGuards(t *testing.T) {
	for name, change := range map[string]func(*Input, protocol.Session){
		"expired":     func(in *Input, _ protocol.Session) { in.Demand.ValidUntil = now },
		"incomplete":  func(in *Input, _ protocol.Session) { in.Complete = false },
		"wrong scope": func(in *Input, _ protocol.Session) { in.Demand.Queue.Scope = "else" },
		"unknown finishing": func(in *Input, s protocol.Session) {
			in.Workers[0].Admission.ClaimsStopped = true
			delete(in.Demand.Included, s)
		},
		"missing occupancy": func(in *Input, s protocol.Session) { in.Demand.Included[s] = nil },
		"double counted":    func(in *Input, _ protocol.Session) { in.Demand.Groups[0].InFlight = 0 },
		"pending ready":     func(in *Input, s protocol.Session) { in.Pending = []Pending{{NodeID: s.Worker.ID}} },
		"overflow":          func(in *Input, _ protocol.Session) { in.Demand.Groups[0].Ready = math.MaxInt64 },
		"duplicate group":   func(in *Input, _ protocol.Session) { in.Demand.Groups = append(in.Demand.Groups, in.Demand.Groups[0]) },
		"cross session":     func(in *Input, s protocol.Session) { s.Generation++; in.Demand.Included[s] = []usage{} },
	} {
		t.Run(name, func(t *testing.T) {
			in := input(5)
			s := add(&in, protocol.Spot, "s", 2, 1)
			change(&in, s)
			d := Default{}.Plan(in)
			if len(d.Blockers) == 0 || d.Quotas != nil || len(d.Create)+len(d.Drain)+len(d.Resume)+len(d.Recycle) != 0 {
				t.Fatal(d)
			}
		})
	}
}

func TestScalarAndBacklog(t *testing.T) {
	in := input(5)
	in.BacklogPerSlot = 2
	add(&in, protocol.Resident, "r", 2, 0)
	add(&in, protocol.Spot, "s", 2, 0)
	if d := (Default{}).Plan(in); d.DemandSlots != 3 || d.SpotQuota != 1 || d.MissingSlots != 0 {
		t.Fatal(d)
	}
	n := 7
	in.Demand.Groups = nil
	in.Demand.TargetSlots = &n
	if d := (Default{}).Plan(in); d.SpotQuota != 5 || d.MissingSlots != 3 || len(d.Create) != 2 {
		t.Fatal(d)
	}
}

// 同构池按独立的标量公式核对不同常驻占用、竞价占用和待领数。
func TestHomogeneousFormula(t *testing.T) {
	for r := 0; r <= 3; r++ {
		for s := 0; s <= 2; s++ {
			for q := 0; q <= 6; q++ {
				in := input(int64(q))
				add(&in, protocol.Resident, "r", 3, r)
				add(&in, protocol.Spot, "s", 2, s)
				d := Default{}.Plan(in)
				if d.SpotQuota != max(0, q+r+s-3) || d.MissingSlots != max(0, q+r+s-5) {
					t.Fatal(r, s, q, d)
				}
			}
		}
	}
}

func TestWeightedDemand(t *testing.T) {
	in := input(6)
	in.BacklogPerSlot = 5
	for weight, want := range map[int64]int{0: 2, 10: 2, 14: 3, 90: 6} {
		in.Demand.Groups[0].ReadyWeight = weight
		if d := (Default{}).Plan(in); d.MissingSlots != want {
			t.Fatal(weight, d)
		}
	}
}
