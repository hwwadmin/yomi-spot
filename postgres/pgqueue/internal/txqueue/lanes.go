package txqueue

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 仅拆分已由 Review 验证的同构、单来源授权。每个竞价 Grant 的额度之和
// 不超过 SpotQuota，旧会话或降额后的超量在途工作仍然走整池裁决。
func independent(a task.Allocation, active []Attempt) bool {
	if len(a.Grants) < 2 || len(a.Finishing) > 0 || len(a.RouteQuotas) > 0 {
		return false
	}
	first := a.Grants[0]
	if len(first.Allowance.Capacity.Routes) != 1 {
		return false
	}
	route := first.Allowance.Capacity.Routes[0]
	budget := a.SpotQuota
	available := make(map[protocol.Session]int, len(a.Grants))
	for _, g := range a.Grants {
		p := g.Allowance
		if _, duplicate := available[g.Session]; duplicate {
			return false
		}
		if g.Session.Worker.Source != first.Session.Worker.Source || len(p.Capacity.Routes) != 1 || p.Capacity.Routes[0] != route || len(p.RouteQuotas) != 0 || p.Quota < 0 {
			return false
		}
		if g.Session.Worker.Source == protocol.Spot {
			if budget < p.Quota {
				return false
			}
			budget -= p.Quota
		}
		available[g.Session] = p.Quota
	}
	for _, v := range active {
		s := v.Execution.ID.Session
		if available[s] <= 0 || v.Execution.Route != route {
			return false
		}
		available[s]--
	}
	return true
}

func (t *Tx) ReplaceLanes(ctx context.Context, a task.Allocation, allow bool, active []Attempt) error {
	// 与控制行更新同事务。每笔并行领取也更新对应行，旧快照覆盖并发领取时
	// DELETE 将发生序列化冲突，强制重新获取占用，不能漏掉刚刚生效的执行。
	if _, err := t.ExecContext(ctx, "DELETE FROM "+t.Schema+".claim_lanes WHERE pool=$1", t.Key); err != nil {
		return err
	}
	if !allow || !independent(a, active) {
		return nil
	}
	type lane struct {
		Session string
		Grant   task.Allocation
	}
	rows := make([]lane, len(a.Grants))
	for i, g := range a.Grants {
		one := a
		one.Grants = a.Grants[i : i+1]
		if g.Session.Worker.Source == protocol.Spot {
			one.SpotQuota = g.Allowance.Quota
		}
		rows[i] = lane{Key(g.Session), one}
	}
	_, err := t.ExecContext(ctx, "INSERT INTO "+t.Schema+".claim_lanes(pool,session_id,allocation_id,allocation) SELECT $1,x->>'Session',$2::jsonb,x->'Grant' FROM jsonb_array_elements($3::jsonb) x", t.Key, Key(a.ID), Key(rows))
	return err
}

var ErrWholePool = errors.New("whole pool required")

// pin 在可串行化事务取得快照之前排队。仅用于显式启用并行领取的直连池。
// 控制事务独占，领取和提交共享，续期不参与。
// 解锁失败必须丢弃物理连接，不能把会话锁归还连接池。
func (db *DB) pin(ctx context.Context, q protocol.QueueRef) (func(), error) {
	conn, err := db.Conn.Conn(ctx)
	if err != nil {
		return nil, err
	}
	discard := func() { _ = conn.Raw(func(any) error { return driver.ErrBadConn }); _ = conn.Close() }
	if _, err = conn.ExecContext(ctx, "SELECT pg_advisory_lock($1,hashtext($2))", controlKey, Key(q)); err != nil {
		discard()
		return nil, err
	}
	db.pinned = conn
	return func() {
		end, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var ok bool
		if err := conn.QueryRowContext(end, "SELECT pg_advisory_unlock($1,hashtext($2))", controlKey, Key(q)).Scan(&ok); err != nil || !ok {
			discard()
			return
		}
		_ = conn.Close()
	}, nil
}

const controlKey = 1936715636

func shared(ctx context.Context, tx *sql.Tx, q protocol.QueueRef) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1,hashtext($2))", controlKey, Key(q))
	return err
}

// 共享控制锁阻止安装/撤销与本次领取交错。会话行更新为并发同会话请求
// 建立快照屏障，查证、失效检查和有效占用读取只需一次往返。
func (db DB) bindLane(ctx context.Context, tx *sql.Tx, q protocol.QueueRef, r task.ClaimRequest) (*Tx, error) {
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1,hashtext($2)),set_config('jit','off',true)", controlKey, Key(q)); err != nil {
		return nil, err
	}
	t := &Tx{Tx: tx, Schema: db.Schema, Ref: q, Key: Key(q.Pool), writing: true, Parallel: true}
	query := fmt.Sprintf(`WITH authority AS (
 SELECT l.pool,l.session_id FROM %[1]s.control c
 JOIN %[1]s.queue_identity i ON i.scope=$2
 JOIN %[1]s.claim_lanes l ON l.pool=c.pool AND l.session_id=$4 AND l.allocation_id=c.allocation_id
 WHERE c.pool=$1 AND c.kind=$3 FOR SHARE OF c
 )
 UPDATE %[1]s.claim_lanes l SET revision=l.revision+1
 FROM authority a WHERE l.pool=a.pool AND l.session_id=a.session_id
 RETURNING l.revision::text,l.allocation,clock_timestamp(),
 (SELECT data FROM %[1]s.claims WHERE pool=$1 AND session_id=$4 AND request_id=$5),
 EXISTS(SELECT 1 FROM %[1]s.invalidations WHERE pool=$1 AND session_id=$4),
 (SELECT json_agg(data) FROM %[1]s.attempts WHERE pool=$1 AND active AND data#>>'{Execution,ID,Session,ID}'=$6)`, db.Schema)
	var auth, held []byte
	err := tx.QueryRowContext(ctx, query, t.Key, q.Scope, db.Kind, Key(r.Session), r.RequestID, r.Session.ID).Scan(&t.Version, &auth, &t.At, &t.lookup, &t.invalid, &held)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrWholePool
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(auth, &t.Allocation); err != nil {
		return nil, err
	}
	if t.Allocation.Queue != q || len(t.Allocation.Grants) != 1 || t.Allocation.Grants[0].Session != r.Session {
		return nil, ErrScope
	}
	t.At = t.At.UTC()
	if held != nil {
		var attempts []Attempt
		if err = json.Unmarshal(held, &attempts); err != nil {
			return nil, err
		}
		for _, a := range attempts {
			if a.Execution.ID.Session != r.Session {
				continue
			}
			if !t.At.Before(a.Execution.ExpiresAt) {
				return nil, ErrWholePool
			}
			t.held = append(t.held, a)
		}
	}
	return t, nil
}

// 同一进程只让少量并发请求进入 SQL，按队列隔离多连接池。锁在取快照前取得。
var lanes = struct {
	sync.Mutex
	byQueue map[protocol.QueueRef]*laneGate
}{byQueue: map[protocol.QueueRef]*laneGate{}}

type laneGate struct {
	tokens       chan struct{}
	users, limit int
}

func takeLane(ctx context.Context, q protocol.QueueRef) (func(), error) {
	lanes.Lock()
	g := lanes.byQueue[q]
	if g == nil {
		g = &laneGate{tokens: make(chan struct{}, 8)}
		lanes.byQueue[q] = g
	}
	g.users++
	// 同池少量领取保持两路。在数百个请求集中排队时逐步增加并发，
	// 上限八路，避免把续租和提交挤出连接池。一次突发结束即删除。
	for g.limit < min(cap(g.tokens), 2+2*(g.users/128)) {
		g.limit++
		g.tokens <- struct{}{}
	}
	lanes.Unlock()
	drop := func() {
		lanes.Lock()
		g.users--
		if g.users == 0 {
			delete(lanes.byQueue, q)
		}
		lanes.Unlock()
	}
	select {
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	case <-g.tokens:
		return func() { g.tokens <- struct{}{}; drop() }, nil
	}
}
