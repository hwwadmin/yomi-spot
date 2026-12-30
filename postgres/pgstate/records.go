package pgstate

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// 一个变更中的同一身份可出现多次（例如同批注册与离开）。与 Snapshot.Apply 一样，
// 保留首次插入的位置，取末次内容。采购只接受第一次登记。
type record struct {
	Kind string
	ID   any
	Body any
}

func records(c state.Change) (writes []record, remove []record) {
	type key struct {
		kind string
		id   any
	}
	positions := map[key]int{}
	put := func(kind string, id, body any) {
		k := key{kind, id}
		if i, ok := positions[k]; ok {
			if kind != "purchase" {
				writes[i].Body = body
			}
			return
		}
		positions[k] = len(writes)
		writes = append(writes, record{kind, id, body})
	}
	for _, n := range c.Nodes {
		put("node", n.Owner.NodeID, n)
	}
	for _, r := range c.Sessions {
		put("session", r.ID, r)
	}
	for _, o := range c.Operations {
		put("operation", o.ID, o)
	}
	for _, n := range c.Notifications {
		put("notification", n.ID, n)
	}
	for _, b := range c.Purchases {
		put("purchase", b.OperationID, b)
	}
	for id, paused := range c.ResidentMaintenance {
		if paused {
			put("maintenance", id, id)
		} else {
			remove = append(remove, record{Kind: "maintenance", ID: id})
		}
	}
	return
}

func (s *store) writeRecords(ctx context.Context, tx *sql.Tx, c state.Change) error {
	p := c.Lease.Pool
	writes, remove := records(c)
	if !c.PruneEndedBefore.IsZero() {
		// 只有清理才需要跨记录判断。持有池锁，复用核心的通知、退避和部署熔断保护。
		snap := state.Snapshot{Pool: p}
		if err := s.readRecords(ctx, tx, &snap); err != nil {
			return err
		}
		remove = append(remove, expired(&snap, c.PruneEndedBefore)...)
	}
	if len(remove) > 0 {
		data, err := json.Marshal(remove)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `WITH gone AS (
			SELECT x->>'Kind' kind,x->'ID' id FROM jsonb_array_elements($3::jsonb) x
		), archived AS (
			UPDATE `+s.schema+`.pool_records r SET archived_at=statement_timestamp() FROM gone g
			WHERE r.namespace=$1 AND r.pool=$2 AND r.kind='session' AND r.kind=g.kind AND r.id=g.id AND r.archived_at IS NULL
		)
		DELETE FROM `+s.schema+`.pool_records r USING gone g
		WHERE r.namespace=$1 AND r.pool=$2 AND r.kind<>'session' AND r.kind=g.kind AND r.id=g.id`, p.Namespace, p.Name, string(data))
		if err != nil {
			return err
		}
	}
	if len(writes) == 0 {
		return nil
	}
	data, err := json.Marshal(writes)
	if err != nil {
		return err
	}
	// 同一条语句中，直接查表看到变更前的记录，RETURNING 给出本次写入。
	// 只为新增的常驻会话检查换代，改指令或离开不会触发归档。
	var n int
	var ids []byte
	err = tx.QueryRowContext(ctx, `WITH saved AS (
		INSERT INTO `+s.schema+`.pool_records AS r(namespace,pool,kind,id,body)
		SELECT $1,$2,x->>'Kind',x->'ID',x->'Body'
		FROM jsonb_array_elements($3::jsonb) WITH ORDINALITY a(x,pos) ORDER BY pos
		ON CONFLICT(namespace,pool,kind,id) DO UPDATE SET
			body=CASE WHEN r.kind='purchase' THEN r.body ELSE excluded.body END
		WHERE r.archived_at IS NULL RETURNING kind,id
	)
	SELECT count(*),jsonb_agg(id#>>'{Worker,ID}') FILTER (
		WHERE kind='session' AND id#>>'{Worker,Source}'='resident'
		AND NOT EXISTS (SELECT 1 FROM `+s.schema+`.pool_records old
			WHERE old.namespace=$1 AND old.pool=$2 AND old.kind='session' AND old.id=saved.id)
	) FROM saved`, p.Namespace, p.Name, string(data)).Scan(&n, &ids)
	if err != nil {
		return err
	}
	if n != len(writes) {
		return ErrConflict
	}
	if len(ids) == 0 {
		return nil
	}
	// 只检查本次涉及的身份。旧代即使异常断开、没有 Leave，也不能再成为当前会话。
	_, err = tx.ExecContext(ctx, `WITH ranked AS MATERIALIZED (
		SELECT seq,row_number() OVER (PARTITION BY id#>>'{Worker,ID}' ORDER BY (id->>'Generation')::numeric DESC,seq DESC) AS pos
		FROM `+s.schema+`.pool_records WHERE namespace=$1 AND pool=$2 AND kind='session' AND archived_at IS NULL
		 AND id#>>'{Worker,Source}'='resident' AND id#>>'{Worker,ID}' = ANY(ARRAY(SELECT jsonb_array_elements_text($3::jsonb)))
	)
	UPDATE `+s.schema+`.pool_records r SET archived_at=statement_timestamp() FROM ranked
	WHERE ranked.pos>1 AND r.namespace=$1 AND r.pool=$2 AND r.archived_at IS NULL AND r.seq=ranked.seq`, p.Namespace, p.Name, string(ids))
	return err
}

func expired(snap *state.Snapshot, cut time.Time) []record {
	old := snap.PrunableNodes(cut)
	var remove []record
	ops := map[string]bool{}
	for _, n := range snap.Nodes {
		if old[n.Owner.NodeID] {
			remove = append(remove, record{Kind: "node", ID: n.Owner.NodeID})
			ops[n.Owner.CreateOperationID] = true
		}
	}
	for _, o := range snap.Operations {
		if old[o.NodeID] {
			remove = append(remove, record{Kind: "operation", ID: o.ID})
		}
	}
	for _, b := range snap.Purchases {
		if ops[b.OperationID] && b.At.Before(cut) {
			remove = append(remove, record{Kind: "purchase", ID: b.OperationID})
		}
	}
	for _, r := range snap.Sessions {
		if r.ID.Worker.Source == protocol.Spot && old[r.ID.Worker.ID] {
			remove = append(remove, record{Kind: "session", ID: r.ID})
		}
	}
	for _, n := range snap.Notifications {
		if n.Session.Worker.Source == protocol.Spot && old[n.Session.Worker.ID] {
			remove = append(remove, record{Kind: "notification", ID: n.ID})
		}
	}
	return remove
}

func decodeRow[T any](data []byte, dst *[]T) error {
	var item T
	if err := json.Unmarshal(data, &item); err != nil {
		return err
	}
	*dst = append(*dst, item)
	return nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// 用同一条语句的 MVCC 快照读取池头和明细，保持各类记录的首次插入次序。
func (s *store) readRecords(ctx context.Context, db queryer, snap *state.Snapshot) error {
	p := snap.Pool
	rows, err := db.QueryContext(ctx, `SELECT kind,body,revision FROM (
		SELECT 'header' AS kind,header AS body,revision,0 AS seq FROM `+s.schema+`.pools WHERE namespace=$1 AND pool=$2
		UNION ALL
		SELECT kind,body,0,seq FROM `+s.schema+`.pool_records WHERE namespace=$1 AND pool=$2 AND archived_at IS NULL
	) r ORDER BY seq`, p.Namespace, p.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var data []byte
		var revision uint64
		if err = rows.Scan(&kind, &data, &revision); err != nil {
			return err
		}
		switch kind {
		case "header":
			err = json.Unmarshal(data, snap)
			snap.Pool, snap.Revision = p, revision
		case "node":
			err = decodeRow(data, &snap.Nodes)
		case "session":
			err = decodeRow(data, &snap.Sessions)
		case "operation":
			err = decodeRow(data, &snap.Operations)
		case "notification":
			err = decodeRow(data, &snap.Notifications)
		case "purchase":
			err = decodeRow(data, &snap.Purchases)
		case "maintenance":
			var id string
			err = json.Unmarshal(data, &id)
			if snap.ResidentMaintenance == nil {
				snap.ResidentMaintenance = map[string]bool{}
			}
			snap.ResidentMaintenance[id] = true
		default:
			return errors.New("unknown state record")
		}
		if err != nil {
			return err
		}
	}
	return rows.Err()
}
