package engine

import (
	"context"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

func (p *pool) deploymentID(n state.Node) string {
	for _, op := range p.snapshot.Operations {
		if op.ID == n.Owner.CreateOperationID && op.Kind == state.Create && op.NodeID == n.Owner.NodeID {
			return op.LaunchedDeploymentID
		}
	}
	return ""
}

// 以原创建占位为起点，镜像启动和 Worker 重启都不能重置就绪时限。
func (p *pool) startupFailure(n state.Node, now time.Time) string {
	if n.Phase != state.Deploying || p.config.Spot == nil {
		return ""
	}
	if n.Deployment != nil && n.Deployment.FailureCode != "" {
		return "deployment_failed"
	}
	timeout := p.config.Spot.Deployment.ReadyTimeout
	if timeout > 0 && !now.Before(n.ReservedAt.Add(timeout)) {
		return "deployment_timeout"
	}
	return ""
}

func (p *pool) deploymentBlocked() bool {
	d := p.config.Spot.Deployment
	if d.MaxConsecutiveFailures <= 0 {
		return false
	}
	failures := 0
	for i := len(p.snapshot.Nodes) - 1; i >= 0; i-- {
		n := p.snapshot.Nodes[i]
		if p.deploymentID(n) != d.Artifact.Build.DeploymentID {
			continue
		}
		if !n.ReadyAt.IsZero() {
			break
		}
		if n.AnomalyCode == "deployment_failed" || n.AnomalyCode == "deployment_timeout" {
			failures++
		}
		if failures >= d.MaxConsecutiveFailures {
			return true
		}
	}
	return false
}

// 尚未就绪的节点没有执行许可。仅在平台和归属均已核实后关闭失败的启动。
func (p *pool) reapStartup(ctx context.Context, n state.Node, reason string) error {
	if n.Observed != provider.Running && n.Observed != provider.Stopped {
		return nil
	}
	id := protocol.WorkerID{Pool: n.Owner.Pool, ID: n.Owner.NodeID, Source: protocol.Spot}
	if m := p.members[id]; m != nil {
		m.intent = protocol.Stop
		m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Stop}
		m.InstalledGrant = nil
	}
	n.AnomalyCode = reason
	return p.terminate(ctx, n)
}
