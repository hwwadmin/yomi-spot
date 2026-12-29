package pgqueue

import (
	"context"
	"slices"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func (v view) usage() task.UsageBySession {
	used := task.UsageBySession{}
	for _, a := range v.active {
		s, r := a.Execution.ID.Session, a.Execution.Route
		rows := used[s]
		i := slices.IndexFunc(rows, func(u protocol.RouteUsage) bool { return u.Route == r })
		if i < 0 {
			rows = append(rows, protocol.RouteUsage{Route: r})
			i = len(rows) - 1
		}
		rows[i].Slots++
		used[s] = rows
	}
	return used
}

func (v view) facts(t *txqueue.Tx, next task.Allocation) task.DispatchFacts {
	f := task.DispatchFacts{At: t.At, Version: t.Version, Complete: true, Allocation: t.Allocation, Occupied: v.usage(), Reservations: t.Reservations}
	for _, j := range v.ready {
		f.Ready = append(f.Ready, task.ReadyRange{Route: j.Route, Count: 1})
	}
	for _, a := range []task.Allocation{t.Allocation, next} {
		for _, s := range a.Finishing {
			if f.Occupied[s] == nil {
				f.Occupied[s] = []protocol.RouteUsage{}
			}
		}
		for _, g := range a.Grants {
			if f.Occupied[g.Session] == nil {
				f.Occupied[g.Session] = []protocol.RouteUsage{}
			}
			if g.Session.Worker.Source != protocol.Resident {
				continue
			}
			for _, r := range g.Allowance.Capacity.Routes {
				match := func(p task.ResidentProgress) bool { return p.Session == g.Session && p.Route == r }
				if slices.ContainsFunc(f.Progress, match) {
					continue
				}
				p := task.ResidentProgress{Session: g.Session, Route: r}
				if i := slices.IndexFunc(t.Progress, match); i >= 0 {
					p = t.Progress[i]
				}
				f.Progress = append(f.Progress, p)
			}
		}
	}
	return f
}

func (q *queue) Sample(ctx context.Context, r task.SampleRequest) (d task.Demand, err error) {
	_, err = q.run(ctx, r.Queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		v, err := q.read(ctx, t)
		if err != nil {
			return err
		}
		d = task.Demand{Queue: t.Ref, SampleID: r.SampleID, SampledAt: t.At, ValidUntil: t.At.Add(q.valid), Included: task.UsageBySession{}}
		group := func(r protocol.Route) *task.GroupDemand {
			for i := range d.Groups {
				if d.Groups[i].Route == r {
					return &d.Groups[i]
				}
			}
			d.Groups = append(d.Groups, task.GroupDemand{Route: r})
			return &d.Groups[len(d.Groups)-1]
		}
		for _, j := range v.ready {
			g := group(j.Route)
			since := j.ReadyAt
			if j.RetryAt.After(since) {
				since = j.RetryAt
			}
			if since.IsZero() {
				since = t.At
			}
			if g.Ready == 0 || since.Before(g.OldestReadyAt) {
				g.OldestReadyAt = since
			}
			g.Ready++
		}
		for _, a := range v.active {
			group(a.Execution.Route).InFlight++
		}
		used := v.usage()
		for _, set := range [][]protocol.Session{r.Members, r.Finishing} {
			for _, s := range set {
				if sessionRef(s) != t.Ref {
					return txqueue.ErrScope
				}
				d.Included[s] = append([]protocol.RouteUsage{}, used[s]...)
			}
		}
		return nil
	})
	return
}

func (q *queue) UnfinishedTypes(ctx context.Context, ref protocol.QueueRef) (types []protocol.TaskType, err error) {
	_, err = q.run(ctx, ref, false, func(ctx context.Context, t *txqueue.Tx) error {
		v, err := q.read(ctx, t)
		types = v.types
		return err
	})
	return
}

func (q *queue) ApplyAdmission(ctx context.Context, r task.AdmissionRequest) (receipt task.AdmissionReceipt, err error) {
	a := r.Allocation
	if r.Review == nil || a.RetryDelays == nil {
		return receipt, errInvalid
	}
	_, err = q.run(ctx, a.Queue, true, func(ctx context.Context, t *txqueue.Tx) error {
		v, err := q.read(ctx, t)
		if err != nil {
			return err
		}
		f := v.facts(t, a)
		plan, err := r.Review(f)
		if err != nil {
			return err
		}
		if plan.Version != t.Version || plan.Install != (t.Allocation.ID != a.ID) {
			return txqueue.ErrStale
		}
		if plan.Install {
			t.Allocation = a
		}
		t.Progress, t.Reservations = f.Progress, plan.Reservations
		if err = t.SaveControl(ctx, plan.Install); err != nil {
			return err
		}
		receipt = task.AdmissionReceipt{Queue: t.Ref, ID: a.ID, ObservedAt: t.At, ReviewVersion: plan.Version, Reservations: plan.Reservations, Stalled: plan.Stalled}
		return t.Before(ctx, plan.ValidUntil)
	})
	if err != nil {
		return task.AdmissionReceipt{}, err
	}
	return
}
