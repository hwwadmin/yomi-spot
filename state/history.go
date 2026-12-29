package state

import (
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// PrunableNodes 返回可清理的已结束节点，保留未投递通知、云退避和连续启动失败的证据。
// 维护和提交使用相同的快照及截止时间，不读取本机时钟。
func (s *Snapshot) PrunableNodes(cut time.Time) map[string]bool {
	old := map[string]bool{}
	for _, n := range s.Nodes {
		if n.Phase == Ended && !n.EndedAt.IsZero() && n.EndedAt.Before(cut) {
			old[n.Owner.NodeID] = true
		}
	}
	if len(old) == 0 {
		return old
	}
	deployments := map[string]string{}
	for _, o := range s.Operations {
		if o.Kind == Create {
			deployments[o.ID] = o.LaunchedDeploymentID
		}
		if o.RetryAt.After(cut) {
			delete(old, o.NodeID)
		}
	}
	for _, note := range s.Notifications {
		if note.Session.Worker.Source == protocol.Spot && note.DeliveredAt.IsZero() {
			delete(old, note.Session.Worker.ID)
		}
	}
	for _, session := range s.Sessions {
		if session.ID.Worker.Source == protocol.Spot && session.InvalidatedAt.IsZero() {
			delete(old, session.ID.Worker.ID)
		}
	}
	// 每个部署最近一次就绪之后的失败要继续参与熔断，不能因历史清理再次下单。
	lastReady := map[string]string{}
	for _, n := range slices.Backward(s.Nodes) {
		deployment := deployments[n.Owner.CreateOperationID]
		if !n.ReadyAt.IsZero() {
			lastReady[deployment] = n.Owner.NodeID
		} else if n.AnomalyCode == "deployment_failed" || n.AnomalyCode == "deployment_timeout" {
			if lastReady[deployment] == "" {
				delete(old, n.Owner.NodeID)
			} else if !old[n.Owner.NodeID] {
				delete(old, lastReady[deployment])
			}
		}
	}
	return old
}

func prune(s *Snapshot, cut time.Time) {
	old := s.PrunableNodes(cut)
	if len(old) == 0 {
		return
	}
	ops := map[string]bool{}
	s.Nodes = slices.DeleteFunc(s.Nodes, func(n Node) bool {
		if !old[n.Owner.NodeID] {
			return false
		}
		ops[n.Owner.CreateOperationID] = true
		return true
	})
	s.Operations = slices.DeleteFunc(s.Operations, func(o Operation) bool { return old[o.NodeID] })
	s.Purchases = slices.DeleteFunc(s.Purchases, func(p Purchase) bool { return ops[p.OperationID] && p.At.Before(cut) })
	s.Sessions = slices.DeleteFunc(s.Sessions, func(v Session) bool { return v.ID.Worker.Source == protocol.Spot && old[v.ID.Worker.ID] })
	s.Notifications = slices.DeleteFunc(s.Notifications, func(n Notification) bool {
		return n.Session.Worker.Source == protocol.Spot && old[n.Session.Worker.ID]
	})
}
