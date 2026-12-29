package engine

import (
	"context"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/planner"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

// SetMaintenance 使用同一次快照变更禁止新领取和自动伸缩。重复请求可重试未确认的队列撤权。
func (e *runtime) SetMaintenance(ctx context.Context, id protocol.Pool, paused bool) error {
	return e.withPool(ctx, id, func(p *pool) error {
		return p.setPause(ctx, state.Pause{Scaling: paused, Claims: paused})
	})
}

// 停领覆盖新注册和重连的成员，不覆盖单机维护命令。恢复时仍须走正常授权。
func (e *runtime) SetClaimsPaused(ctx context.Context, id protocol.Pool, paused bool) error {
	return e.withPool(ctx, id, func(p *pool) error {
		next := p.snapshot.Pause
		next.Claims = paused
		return p.setPause(ctx, next)
	})
}

func (p *pool) setPause(ctx context.Context, next state.Pause) error {
	if err := p.recordPause(ctx, next); err != nil || !next.Claims {
		return err
	}
	// 先停止分发旧许可。队列回执丢失时保留暂停意图，下次按更高版本重试。
	for _, m := range p.members {
		m.Issued = p.desired(m, planner.Decision{})
		m.InstalledGrant = nil
	}
	return p.authorize(ctx, planner.Decision{})
}

func (p *pool) recordPause(ctx context.Context, next state.Pause) error {
	wasPaused := p.snapshot.Pause.Claims
	if p.snapshot.Pause != next {
		if err := p.commit(ctx, state.Change{Pause: &next}); err != nil {
			return err
		}
	}
	if wasPaused && !next.Claims {
		// 等待原先停领的在线成员重新自检。未响应者不能无限阻塞扩容。
		now := time.Now()
		for _, m := range p.members {
			if m.Issued.Intent == protocol.Pause && m.intent == protocol.Run && now.Sub(m.ReceivedAt) < p.policy.HeartbeatTimeout {
				m.resumeUntil = now.Add(p.policy.HeartbeatTimeout)
			}
		}
	}
	p.nextReview = time.Time{}
	return nil
}

func (p *pool) maintained(w protocol.WorkerID) bool {
	return w.Source == protocol.Resident && p.snapshot.ResidentMaintenance[w.ID]
}

// 只撤销指定身份的新增授权，保留在途执行和其他成员的既有额度。
func (e *runtime) SetResidentMaintenance(ctx context.Context, id protocol.Pool, resident string, paused bool) error {
	return e.withPool(ctx, id, func(p *pool) error {
		w := protocol.WorkerID{Pool: id, Source: protocol.Resident, ID: resident}
		if resident == "" || !slices.ContainsFunc(p.config.Residents, func(r Resident) bool { return r.ID == resident }) && (paused || !p.maintained(w)) {
			return errPool
		}
		if p.maintained(w) != paused {
			if err := p.commit(ctx, state.Change{ResidentMaintenance: map[string]bool{resident: paused}}); err != nil {
				return err
			}
		}
		p.nextReview = time.Time{}
		if m := p.members[w]; m != nil {
			if paused {
				m.Issued = p.desired(m, planner.Decision{})
				m.InstalledGrant = nil
				m.resumeUntil = time.Time{}
			} else if m.Issued.Intent == protocol.Pause && m.intent == protocol.Run && !p.snapshot.Pause.Claims {
				m.resumeUntil = time.Now().Add(p.policy.HeartbeatTimeout)
			}
		}
		if !paused || p.deps.Queue.Admission == nil {
			return nil
		}
		a := p.allocation
		grants := slices.DeleteFunc(slices.Clone(a.Grants), func(g task.Grant) bool { return g.Session.Worker == w })
		if len(grants) == len(a.Grants) && p.proposedRevision <= a.ID.Revision {
			return nil
		}
		a.Grants = grants
		a.ID = protocol.AllocationID{Epoch: p.lease.Epoch, Revision: max(p.proposedRevision, a.ID.Revision) + 1}
		_, err := p.install(ctx, a, nil)
		return err
	})
}

func (p *pool) retiring(id string) bool {
	for _, n := range p.snapshot.Nodes {
		if n.Owner.NodeID == id {
			return !n.DrainStartedAt.IsZero() && n.Phase != state.Ended
		}
	}
	return false
}

// RequestRecycle 持久化指定节点的排空请求。后续由现有退役流程推进，重复请求不重置超时。
func (e *runtime) RequestRecycle(ctx context.Context, r RecycleRequest) error {
	return e.withPool(ctx, r.Owner.Pool, func(p *pool) error {
		for _, n := range p.snapshot.Nodes {
			if n.Owner != r.Owner || n.Instance == nil || *n.Instance != r.Instance {
				continue
			}
			if n.Phase == state.Terminating || n.Phase == state.Ended {
				return nil
			}
			if n.Phase != state.Ready || n.AnomalyCode == "spot_interrupted" {
				return errOwnership
			}
			if n.AnomalyCode == "manual_drain" {
				return nil
			}
			m := p.members[protocol.WorkerID{Pool: r.Owner.Pool, Source: protocol.Spot, ID: r.Owner.NodeID}]
			if m == nil || m.intent == protocol.Stop || !m.alive(time.Now(), p.policy.HeartbeatTimeout) || !p.owned(ctx, n) {
				return errOwnership
			}
			n.AnomalyCode = "manual_drain"
			if n.DrainStartedAt.IsZero() {
				n.DrainStartedAt = time.Now()
			}
			if err := p.commit(ctx, state.Change{Nodes: []state.Node{n}}); err != nil {
				return err
			}
			m.intent, m.draining, m.InstalledGrant = protocol.Drain, false, nil
			m.Issued = p.desired(m, planner.Decision{})
			p.nextReview = time.Time{}
			return nil
		}
		return errOwnership
	})
}
