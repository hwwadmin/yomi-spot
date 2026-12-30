package state

import (
	"slices"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func merge[T any, K comparable](rows, updates []T, key func(T) K) []T {
	if len(updates) == 0 {
		return rows
	}
	if len(updates) == 1 {
		id := key(updates[0])
		for i := range rows {
			if key(rows[i]) == id {
				rows[i] = updates[0]
				return rows
			}
		}
		return append(rows, updates[0])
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

// Apply 在当前快照上合并一次变更，包括历史清理和单机维护。
// 存储实现负责在同一事务校验租约、队列归属、修订号，递增修订并持久化快照及事件。
func (snap *Snapshot) Apply(c Change) {
	snap.LastCommitID = c.CommitID
	if len(c.ResidentMaintenance) > 0 {
		if snap.ResidentMaintenance == nil {
			snap.ResidentMaintenance = map[string]bool{}
		}
		for id, paused := range c.ResidentMaintenance {
			if paused {
				snap.ResidentMaintenance[id] = true
			} else {
				delete(snap.ResidentMaintenance, id)
			}
		}
	}
	if !c.PruneEndedBefore.IsZero() {
		prune(snap, c.PruneEndedBefore)
	}
	if q := c.QueueChange; q != nil {
		snap.QueueScope, snap.QueueOperationID = q.To, q.OperationID
	}
	if c.Pause != nil {
		snap.Pause = *c.Pause
	}
	if c.Scaling != nil {
		snap.Scaling = *c.Scaling
	}
	snap.LastReasonCode = c.ReasonCode
	snap.Nodes = merge(snap.Nodes, c.Nodes, func(v Node) string { return v.Owner.NodeID })
	previous := len(snap.Sessions)
	snap.Sessions = merge(snap.Sessions, c.Sessions, func(v Session) protocol.Session { return v.ID })
	if snap.LatestResidentOnly && len(snap.Sessions) > previous {
		latest := make(map[protocol.WorkerID]protocol.Session)
		for _, rec := range snap.Sessions[previous:] {
			id := rec.ID
			if id.Worker.Source == protocol.Resident && latest[id.Worker].Generation <= id.Generation {
				latest[id.Worker] = id
			}
		}
		for _, rec := range snap.Sessions[:previous] {
			id := rec.ID
			if last, ok := latest[id.Worker]; ok && last.Generation < id.Generation {
				latest[id.Worker] = id
			}
		}
		snap.Sessions = slices.DeleteFunc(snap.Sessions, func(rec Session) bool {
			id, changed := latest[rec.ID.Worker]
			return changed && id != rec.ID
		})
	}
	snap.Operations = merge(snap.Operations, c.Operations, func(v Operation) string { return v.ID })
	snap.Notifications = merge(snap.Notifications, c.Notifications, func(v Notification) string { return v.ID })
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
