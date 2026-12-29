// Package snapshot 在状态库与调度内存中按同样的身份合并已确认事实。
package snapshot

import (
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

func merge[T any, K comparable](rows, updates []T, key func(T) K) []T {
	if len(updates) == 0 {
		return rows
	}
	index := make(map[K]int, len(rows))
	for i, r := range rows {
		index[key(r)] = i
	}
	for _, r := range updates {
		if i, ok := index[key(r)]; ok {
			rows[i] = r
		} else {
			index[key(r)] = len(rows)
			rows = append(rows, r)
		}
	}
	return rows
}

func Apply(snap *state.Snapshot, c state.Change) {
	if q := c.QueueChange; q != nil {
		snap.QueueScope, snap.QueueOperationID = q.To, q.OperationID
	}
	if c.Scaling != nil {
		snap.Scaling = *c.Scaling
	}
	snap.LastReasonCode = c.ReasonCode
	snap.Nodes = merge(snap.Nodes, c.Nodes, func(v state.Node) string { return v.Owner.NodeID })
	snap.Sessions = merge(snap.Sessions, c.Sessions, func(v state.Session) protocol.Session { return v.ID })
	snap.Operations = merge(snap.Operations, c.Operations, func(v state.Operation) string { return v.ID })
	snap.Notifications = merge(snap.Notifications, c.Notifications, func(v state.Notification) string { return v.ID })
	for _, buy := range c.Purchases {
		found := false
		for _, old := range snap.Purchases {
			if buy.OperationID == old.OperationID {
				found = true
				break
			}
		}
		if !found {
			snap.Purchases = append(snap.Purchases, buy)
		}
	}
}
