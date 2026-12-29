package engine

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// 失联时不能用本地心跳代替队列事实，换代后仍需检查该节点的旧执行。
func (p *pool) unoccupied(ctx context.Context, id protocol.WorkerID, offline bool) bool {
	reader := p.deps.Queue.Occupancy
	if reader == nil {
		return !offline
	}
	checked := false
	for _, s := range p.snapshot.Sessions {
		if s.ID.Worker != id || s.ID.Scope != p.config.Routing.Queue.Scope {
			continue
		}
		active, err := reader.Active(ctx, s.ID)
		if err != nil || len(active) > 0 {
			return false
		}
		checked = true
	}
	return checked
}

func (p *pool) rolloutBudget() int {
	if p.config.Spot == nil {
		return 0
	}
	left := p.config.Spot.Deployment.MaxUnavailableSlots
	for _, n := range p.snapshot.Nodes {
		if n.Phase == state.Ended {
			continue
		}
		m := p.members[protocol.WorkerID{Pool: n.Owner.Pool, ID: n.Owner.NodeID, Source: protocol.Spot}]
		if n.Phase != state.Ready || !n.DrainStartedAt.IsZero() || m == nil || !m.alive(time.Now(), p.policy.HeartbeatTimeout) || m.Latest.Phase != protocol.Ready || m.intent != protocol.Run || m.draining {
			left -= n.ReservedSlots
		}
	}
	return left
}

// 维护排空不参与普通缩容的恢复决策。到寿命时仍等待执行收尾。
func (p *pool) retire(ctx context.Context, n state.Node, m *member, budget *int) error {
	if p.config.Spot == nil || m.intent == protocol.Stop {
		return nil
	}
	if n.DrainStartedAt.IsZero() {
		limits := p.config.Spot.Scaling.Limits
		target := p.config.Spot.Deployment.Artifact.Build.DeploymentID
		switch {
		case m.intent == protocol.Run && (m.timeoutReason == "command_timeout" || m.timeoutReason == "health_timeout"):
			n.AnomalyCode = m.timeoutReason
		case limits.MaxLifetime > 0 && !time.Now().Before(n.ReservedAt.Add(limits.MaxLifetime-limits.ReplacementLead)):
			n.AnomalyCode = "lifetime_drain"
		case m.intent == protocol.Run && !m.draining && m.Latest.Phase == protocol.Ready && target != "" && p.deploymentID(n) != "" && p.deploymentID(n) != target && n.ReservedSlots <= *budget:
			n.AnomalyCode = "deployment_drain"
		default:
			return nil
		}
		n.DrainStartedAt = time.Now()
		if err := p.commit(ctx, state.Change{Nodes: []state.Node{n}}); err != nil {
			return err
		}
		*budget -= n.ReservedSlots
	}
	m.intent, m.draining, m.InstalledGrant = protocol.Drain, false, nil
	if m.Issued.Intent != protocol.Drain {
		m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Drain}
		return nil
	}
	a := m.Latest.Applied
	if a.Version != m.Issued.Version || !a.ClaimsStopped || !a.Drained || !m.Latest.Occupied.Empty() || !p.unoccupied(ctx, m.ID.Worker, false) {
		return nil
	}
	if err := p.terminate(ctx, n); err != nil {
		return err
	}
	m.intent = protocol.Stop
	m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Stop}
	return nil
}
