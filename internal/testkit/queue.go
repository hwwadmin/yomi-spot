package testkit

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// Queue 是测试用的单路由任务源。互斥区模拟同一个读写事务。
type Queue struct {
	Ref                              protocol.QueueRef
	Route                            protocol.Route
	mu                               sync.Mutex
	ready                            [][]byte
	active                           map[task.ExecutionID]bool
	claims                           map[task.ClaimKey]task.ClaimResult
	progress                         map[protocol.Session]uint64
	allocation                       task.Allocation
	reservations                     []task.Reservation
	finished                         []task.Completion
	Admissions, Maintenance, Samples atomic.Int64
}

func (q *Queue) Submit(data []byte) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.ready = append(q.ready, data)
}
func (q *Queue) Results() []task.Completion {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]task.Completion(nil), q.finished...)
}
func (q *Queue) Scope() protocol.QueueScope { return q.Ref.Scope }
func (q *Queue) Capabilities() protocol.ClaimCapabilities {
	return protocol.ClaimCapabilities{Scope: q.Ref.Scope, Modes: []protocol.ClaimMode{protocol.SingleSource, protocol.AtomicReservation}}
}
func (q *Queue) usage(ids []protocol.Session) task.UsageBySession {
	u := task.UsageBySession{}
	for _, id := range ids {
		u[id] = []protocol.RouteUsage{}
	}
	for x := range q.active {
		if u[x.Session] == nil {
			continue
		}
		if len(u[x.Session]) == 0 {
			u[x.Session] = []protocol.RouteUsage{{Route: q.Route}}
		}
		u[x.Session][0].Slots++
	}
	return u
}
func (q *Queue) Sample(_ context.Context, r task.SampleRequest) (task.Demand, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Samples.Add(1)
	if r.Queue != q.Ref {
		return task.Demand{}, errRejected
	}
	return task.Demand{Queue: q.Ref, SampleID: r.SampleID, SampledAt: time.Now(), ValidUntil: time.Now().Add(time.Minute),
		Groups:   []task.GroupDemand{{Route: q.Route, Ready: int64(len(q.ready)), InFlight: int64(len(q.active))}},
		Included: q.usage(append(r.Members, r.Finishing...))}, nil
}
func (q *Queue) facts(next task.Allocation) task.DispatchFacts {
	f := task.DispatchFacts{Version: "read", At: time.Now(), Complete: true, Allocation: q.allocation, Reservations: q.reservations}
	f.Allocation.Queue = q.Ref
	if len(q.ready) > 0 {
		f.Ready = []task.ReadyRange{{Route: q.Route, Count: int64(len(q.ready))}}
	}
	ids := map[protocol.Session]bool{}
	for _, a := range []task.Allocation{q.allocation, next} {
		for _, g := range a.Grants {
			ids[g.Session] = true
		}
		for _, s := range a.Finishing {
			ids[s] = true
		}
	}
	for x := range q.active {
		ids[x.Session] = true
	}
	var all []protocol.Session
	for id := range ids {
		all = append(all, id)
		if id.Worker.Source == protocol.Resident {
			f.Progress = append(f.Progress, task.ResidentProgress{Session: id, Route: q.Route, Sequence: q.progress[id]})
		}
	}
	f.Occupied = q.usage(all)
	return f
}
func (q *Queue) ApplyAdmission(_ context.Context, r task.AdmissionRequest) (task.AdmissionReceipt, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.Admissions.Add(1)
	f := q.facts(r.Allocation)
	p, err := r.Review(f)
	if err != nil || !time.Now().Before(p.ValidUntil) {
		return task.AdmissionReceipt{}, errRejected
	}
	q.allocation, q.reservations = r.Allocation, p.Reservations
	return task.AdmissionReceipt{Queue: q.Ref, ID: q.allocation.ID, ReviewVersion: p.Version, ObservedAt: f.At, Reservations: p.Reservations, Stalled: p.Stalled}, nil
}
func (q *Queue) Claim(_ context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	k := task.ClaimKey{Session: r.Session, RequestID: r.RequestID}
	if old, ok := q.claims[k]; ok {
		if old.Execution != nil && !q.active[old.Execution.ID] {
			return task.ClaimResult{RequestID: r.RequestID, Decision: task.Lost}, nil
		}
		return old, nil
	}
	result := task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}
	if r.LookupOnly || r.Session.Scope != q.Ref.Scope || r.Session.Worker.Pool != q.Ref.Pool {
		return result, nil
	}
	if q.claims == nil {
		q.claims = make(map[task.ClaimKey]task.ClaimResult)
		q.active = make(map[task.ExecutionID]bool)
		q.progress = make(map[protocol.Session]uint64)
	}
	index := 0
	if q.allocation.ID.Epoch != 0 {
		if r.Decide == nil {
			return result, errRejected
		}
		plan, err := r.Decide(q.facts(q.allocation))
		if err != nil || !time.Now().Before(plan.ValidUntil) {
			return result, errRejected
		}
		q.reservations = plan.NextReservations
		if plan.Limit == 0 {
			result.Reason = plan.Reason
			q.claims[k] = result
			return result, nil
		}
		index = int(plan.Ranges[0].Offset)
	}
	if len(q.ready) > 0 {
		x := task.Execution{ID: task.ExecutionID{Session: r.Session, TaskID: strconv.Itoa(len(q.active) + len(q.finished) + 1), AttemptID: protocol.NewID()}, Route: q.Route}
		result.Execution, result.Payload, result.Decision = &x, &task.Payload{Input: q.ready[index]}, task.Applied
		q.ready = append(q.ready[:index], q.ready[index+1:]...)
		q.active[x.ID] = true
		q.progress[r.Session]++
	}
	q.claims[k] = result
	return result, nil
}
func (q *Queue) Commit(_ context.Context, c task.Completion) (task.Decision, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.active[c.Execution.ID] {
		delete(q.active, c.Execution.ID)
		q.finished = append(q.finished, c)
		return task.Applied, nil
	}
	for _, f := range q.finished {
		if f.Execution.ID == c.Execution.ID {
			return task.Applied, nil
		}
	}
	return task.Lost, nil
}

// Release 在模拟抢占时把原输入交回本地队列。
func (q *Queue) Release(_ context.Context, x task.Execution) (task.Decision, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, c := range q.claims {
		if c.Execution != nil && c.Execution.ID == x.ID && q.active[x.ID] {
			q.ready = append(q.ready, c.Payload.Input)
			delete(q.active, x.ID)
			return task.Applied, nil
		}
	}
	return task.Lost, nil
}

func (q *Queue) Maintain(context.Context, protocol.QueueRef, int) (task.MaintenanceReport, error) {
	q.Maintenance.Add(1)
	return task.MaintenanceReport{}, nil
}
