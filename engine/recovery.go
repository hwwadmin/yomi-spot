package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/reconcile"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func capacityID(c protocol.Capacity) string {
	data, _ := json.Marshal(c)
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

// 仅复核宿主重新注入的容量。不能从候选名或摘要重建创建参数。
func (p *pool) restoreCapacity() {
	if p.config.Spot == nil {
		return
	}
	choices, err := scalingCandidates(p.config, p.deps.Providers, time.Now())
	if err != nil {
		return
	}
	for _, n := range p.snapshot.Nodes {
		if n.Phase == state.Ended || n.CapacityID == "" {
			continue
		}
		for _, choice := range choices {
			if choice.Scope != n.Scope || choice.Spec.Key != n.CandidateKey {
				continue
			}
			cap := protocol.Capacity{Slots: choice.Spec.Slots, Routes: choice.Routes, TypeLimits: choice.TypeLimits}
			if capacityID(cap) == n.CapacityID {
				p.pending[n.Owner.NodeID] = cap
			}
		}
	}
}

func (p *pool) recordObservation(ctx context.Context, c state.Change) error {
	n := c.Nodes[0]
	if n.Phase == state.Ended {
		for _, s := range p.snapshot.Sessions {
			if s.ID.Worker.Source != protocol.Spot || s.ID.Worker.ID != n.Owner.NodeID || !s.InvalidatedAt.IsZero() {
				continue
			}
			s.InvalidatedAt = n.EndedAt
			c.Sessions = append(c.Sessions, s)
			if p.deps.Queue.Recovery != nil {
				c.Notifications = append(c.Notifications, state.Notification{ID: protocol.NewID(), Session: s.ID, ReasonCode: "node_ended"})
			}
		}
	}
	if err := p.commit(ctx, c); err != nil {
		return err
	}
	if n.Phase == state.Ended {
		delete(p.pending, n.Owner.NodeID)
		delete(p.offline, n.Owner.NodeID)
		id := protocol.WorkerID{Pool: n.Owner.Pool, ID: n.Owner.NodeID, Source: protocol.Spot}
		if m := p.members[id]; m != nil {
			m.intent = protocol.Stop
			m.InstalledGrant = nil
		}
	}
	return nil
}

func (p *pool) reconcile(ctx context.Context) error {
	var pending error
	budget := p.rolloutBudget()
	// 同一轮只合并已绑定、未结束实例的普通观测。释放、异常与外部写入仍单独确认。
	var observations state.Change
	for _, n := range p.snapshot.Nodes {
		if p.fenced || ctx.Err() != nil {
			return errOwnership
		}
		if n.Phase == state.Ended {
			id := protocol.WorkerID{Pool: n.Owner.Pool, ID: n.Owner.NodeID, Source: protocol.Spot}
			if m := p.members[id]; m == nil || time.Since(m.ReceivedAt) >= p.policy.HeartbeatTimeout {
				delete(p.members, id)
			}
			continue
		}
		// 在线进程在回收前单独验证。其余节点按原操作查证，包括重启时遗留的占位。
		id := protocol.WorkerID{Pool: n.Owner.Pool, ID: n.Owner.NodeID, Source: protocol.Spot}
		if n.Phase == state.Ready && n.AnomalyCode != "spot_interrupted" {
			m := p.members[id]
			if m != nil && m.alive(time.Now(), p.policy.HeartbeatTimeout) {
				delete(p.offline, id.ID)
				if !p.snapshot.Pause.Scaling || n.AnomalyCode == "manual_drain" {
					if err := p.retire(ctx, n, m, &budget); err != nil {
						pending = err
					}
				}
				continue
			}
			if p.offline == nil {
				p.offline = make(map[string]time.Time)
			}
			if p.offline[id.ID].IsZero() || m != nil && m.ReceivedAt.After(p.offline[id.ID]) {
				p.offline[id.ID] = time.Now()
			}
		}
		var op state.Operation
		for _, o := range p.snapshot.Operations {
			if o.NodeID == n.Owner.NodeID && (o.Kind == state.Terminate) == (n.Phase == state.Terminating) {
				op = o
			}
		}
		cloud := reconcile.Cloud{Provider: p.provider(n.Scope)}
		var c state.Change
		req := reconcile.Pending{Lease: p.lease, Revision: p.snapshot.Revision, Node: n, Operation: op}
		err := p.waitIO(func() error { var err error; c, err = cloud.Reconcile(ctx, req); return err })
		if err != nil {
			pending = err
			continue
		}
		got := c.Nodes[0]
		// 对账已经核实账号、地域、实例与归属。仅对仍可退还的实例重发原操作。
		if got.Phase == state.Terminating && (got.Observed == provider.Running || got.Observed == provider.Stopped) && !terminationBlocked(op) && !time.Now().Before(op.RetryAt) {
			if err := p.sendTermination(ctx, got, op); err != nil {
				pending = err
			}
			continue
		}
		if reason := p.startupFailure(got, time.Now()); reason != "" {
			if n.Instance == nil {
				if err = p.recordObservation(ctx, c); err != nil {
					return err
				}
			}
			if err = p.reapStartup(ctx, got, reason); err != nil {
				pending = err
			}
			continue
		}
		if (!p.snapshot.Pause.Scaling || got.AnomalyCode == "manual_drain") && got.Phase == state.Ready && got.AnomalyCode != "spot_interrupted" && time.Since(p.offline[id.ID]) >= p.policy.OfflineGrace && p.unoccupied(ctx, id, true) {
			got.AnomalyCode = "worker_offline"
			if err := p.terminate(ctx, got); err != nil {
				pending = err
			}
			continue
		}
		if n.Instance != nil && got.Phase == n.Phase && got.Observed == n.Observed && op.Status == c.Operations[0].Status {
			continue
		}
		if n.Instance != nil && got.Phase == n.Phase && got.Phase != state.Ended {
			observations.Nodes = append(observations.Nodes, got)
			observations.Operations = append(observations.Operations, c.Operations...)
			continue
		}
		if err = p.recordObservation(ctx, c); err != nil {
			return err
		}
	}
	if len(observations.Nodes) > 0 {
		if err := p.commit(ctx, observations); err != nil {
			return err
		}
	}
	for _, note := range p.snapshot.Notifications {
		if p.fenced || ctx.Err() != nil {
			return errOwnership
		}
		if !note.DeliveredAt.IsZero() || time.Now().Before(note.RetryAt) {
			continue
		}
		recovery := p.deps.Queue.Recovery
		if recovery == nil || note.Session.Scope != recovery.Scope() {
			pending = errOwnership
			continue
		}
		err := recovery.Recover(ctx, task.Invalidation{NotificationID: note.ID, Session: note.Session, ReasonCode: note.ReasonCode})
		note.Attempts++
		if err != nil {
			note.RetryAt = time.Now().Add(p.policy.ReconcileInterval)
		} else {
			note.DeliveredAt = time.Now()
		}
		if err = p.commit(ctx, state.Change{Notifications: []state.Notification{note}}); err != nil {
			return err
		}
	}
	return pending
}
