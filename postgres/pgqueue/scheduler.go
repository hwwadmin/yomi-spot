package pgqueue

import (
	"context"
	"slices"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func (v view) usage(capacity int) task.UsageBySession {
	used := make(task.UsageBySession, max(len(v.active), capacity))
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
	f := task.DispatchFacts{At: t.At, Version: t.Version, Complete: true, Allocation: t.Allocation, Occupied: v.usage(len(next.Grants) + len(next.Finishing)), Reservations: t.Reservations}
	f.Ready = v.ranges
	type key struct {
		session protocol.Session
		route   protocol.Route
	}
	prior := make(map[key]uint64, len(t.Progress))
	for _, p := range t.Progress {
		prior[key{p.Session, p.Route}] = p.Sequence
	}
	seen := make(map[key]bool, len(t.Progress))
	allocations := []task.Allocation{t.Allocation}
	if next.ID != t.Allocation.ID {
		allocations = append(allocations, next)
	}
	for _, a := range allocations {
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
				k := key{g.Session, r}
				if seen[k] {
					continue
				}
				seen[k] = true
				p := task.ResidentProgress{Session: g.Session, Route: r, Sequence: prior[k]}
				f.Progress = append(f.Progress, p)
			}
		}
	}
	return f
}

func (q *queue) Sample(ctx context.Context, r task.SampleRequest) (d task.Demand, err error) {
	_, err = q.run(ctx, r.Queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		v, err := q.read(ctx, t, sampleRows)
		if err != nil {
			return err
		}
		d = task.Demand{Queue: t.Ref, SampleID: r.SampleID, SampledAt: t.At, ValidUntil: t.At.Add(q.valid), Included: task.UsageBySession{}}
		for _, a := range v.active {
			v.group(a.Execution.Route).InFlight++
		}
		d.Groups = v.groups
		used := v.usage(0)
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
		v, err := q.read(ctx, t, typeRows)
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
		v, err := q.read(ctx, t, reviewRows, a)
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
		allow := plan.Independent && len(plan.Reservations) == 0
		// 首次启用、降额或换代时若旧占用阻止拆分，下次复核可在其结束后恢复。
		// 已安装的混合通道由前缀保护常驻，不随预留序号变化重复重建。
		if q.table != nil && (plan.Install || !t.HasLanes || !q.db.Parallel || !allow && !t.Mixed) {
			if err := t.ReplaceLanes(ctx, a, q.db.Parallel, allow, v.active); err != nil {
				return err
			}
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
