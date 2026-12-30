package txqueue

import (
	"container/list"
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

// 单路由授权已由 BindReview 检查。再确认池、路由和会话额度可以完全拆开，
// 未获授权的旧会话必须有足够的池与路由余额覆盖全部在途。混合池只在保护全部常驻额度后的尾部并行领竞价任务。
func independent(a task.Allocation, active []Attempt) bool {
	if len(a.Grants) < 2 || len(a.Finishing) > 0 || len(a.Grants[0].Allowance.Capacity.Routes) != 1 {
		return false
	}
	route := a.Grants[0].Allowance.Capacity.Routes[0]
	budget := a.SpotQuota
	if len(a.RouteQuotas) > 0 {
		if len(a.RouteQuotas) != 1 || a.RouteQuotas[0].Route != route || a.RouteQuotas[0].Slots > budget {
			return false
		}
		budget = a.RouteQuotas[0].Slots
	}
	available := make(map[protocol.Session]int, len(a.Grants))
	for _, g := range a.Grants {
		p := g.Allowance
		if _, ok := available[g.Session]; ok || len(p.Capacity.Routes) != 1 || p.Capacity.Routes[0] != route || p.Quota < 0 || p.Quota > p.Capacity.Slots {
			return false
		}
		if g.Session.Worker.Source == protocol.Spot {
			if p.Quota > budget {
				return false
			}
			if len(p.RouteQuotas) != 0 || len(a.RouteQuotas) != 0 && p.Quota > 0 {
				if len(p.RouteQuotas) != 1 || p.RouteQuotas[0].Route != route || p.RouteQuotas[0].Slots != p.Quota {
					return false
				}
			}
			budget -= p.Quota
		} else if g.Session.Worker.Source != protocol.Resident || len(p.RouteQuotas) != 0 {
			return false
		}
		available[g.Session] = p.Quota
	}
	for _, v := range active {
		s := v.Execution.ID.Session
		if v.Execution.Route != route {
			return false
		}
		if left, current := available[s]; current {
			if left <= 0 {
				return false
			}
			available[s]--
			continue
		}
		// 无本代授权的会话无法新增执行。其每笔在途都从所有新授权之外
		// 的同路由余额扣除，余额不足时保留整池裁决，不依赖需求采样准确性。
		if len(a.RouteQuotas) != 1 || budget <= 0 || (s.Worker.Source != protocol.Spot && s.Worker.Source != protocol.Resident) {
			return false
		}
		budget--
	}
	return true
}

// 混合池使用不同的投影格式，老版本无法把缺失预留信息的文档当成合法授权。
// revision 在这种投影中只累计成功的常驻领取，空领、查证和拒绝不能重置停滞窗口。
type protectedLane struct {
	Protected int
	Single    task.Allocation
}

func (t *Tx) lockLanes(ctx context.Context) error {
	rows, err := t.QueryContext(ctx, "SELECT CASE WHEN allocation ? 'Protected' THEN session_id END,revision FROM "+t.Schema+".claim_lanes WHERE pool=$1 FOR SHARE", t.Key)
	if err != nil {
		return err
	}
	defer rows.Close()
	var progress map[string]uint64
	for rows.Next() {
		t.HasLanes = true
		var id sql.NullString
		var seq uint64
		if err := rows.Scan(&id, &seq); err != nil {
			return err
		}
		if id.Valid {
			t.Mixed = true
			if seq == 0 {
				continue
			}
			if progress == nil {
				progress = make(map[string]uint64)
			}
			progress[id.String] = seq
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(progress) > 0 {
		for i, p := range t.Progress {
			t.Progress[i].Sequence = max(p.Sequence, progress[Key(p.Session)])
		}
	}
	return nil
}

func (t *Tx) ReplaceLanes(ctx context.Context, a task.Allocation, enabled, allow bool, active []Attempt) error {
	// 与控制行更新同事务。每笔并行领取也更新对应行，旧快照覆盖并发领取时
	// DELETE 将发生序列化冲突，强制重新获取占用，不能漏掉刚刚生效的执行。
	if _, err := t.ExecContext(ctx, "DELETE FROM "+t.Schema+".claim_lanes WHERE pool=$1", t.Key); err != nil {
		return err
	}
	if !enabled || !independent(a, active) {
		return nil
	}
	prefix, spot := 0, false
	for _, g := range a.Grants {
		if g.Session.Worker.Source == protocol.Spot {
			spot = true
			continue
		}
		if g.Allowance.Quota > 4095-prefix {
			return nil
		}
		prefix += g.Allowance.Quota
	}
	mixed := spot && prefix > 0
	if !allow && !mixed {
		return nil
	}
	type lane struct {
		Session  string
		Grant    any
		Sequence uint64
	}
	rows := make([]lane, len(a.Grants))
	seq := make(map[protocol.Session]uint64)
	if mixed {
		for _, p := range t.Progress {
			seq[p.Session] = p.Sequence
		}
	}
	for i, g := range a.Grants {
		one := a
		one.Grants = a.Grants[i : i+1]
		if g.Session.Worker.Source == protocol.Spot {
			one.SpotQuota = g.Allowance.Quota
			one.RouteQuotas = g.Allowance.RouteQuotas
		}
		rows[i] = lane{Session: Key(g.Session), Grant: one}
		if mixed {
			rows[i].Grant = protectedLane{Protected: prefix, Single: one}
			rows[i].Sequence = seq[g.Session]
		}
	}
	_, err := t.ExecContext(ctx, "INSERT INTO "+t.Schema+".claim_lanes(pool,session_id,allocation_id,allocation,revision) SELECT $1,x->>'Session',$2::jsonb,x->'Grant',(x->>'Sequence')::bigint FROM jsonb_array_elements($3::jsonb) x", t.Key, Key(a.ID), Key(rows))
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
	t := &Tx{Tx: tx, Schema: db.Schema, Ref: q, Key: Key(q.Pool), writing: true, Parallel: true}
	// 另一事务可能在绑定授权与扫描候选之间提交。届时任务锁已释放，
	// 旧快照仍能看到该候选。只把当前库已授予的单 bigint 排他锁作为跳过提示。
	// 两个 int 的控制锁属于另一个键空间。遗漏的键仍按原流程抢锁、冲突重试。
	if r.LookupOnly {
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1,hashtext($2)),set_config('jit','off',true)", controlKey, Key(q)); err != nil {
			return nil, err
		}
	} else {
		err := tx.QueryRowContext(ctx, `SELECT ARRAY(
			SELECT (classid::bigint << 32) | objid::bigint FROM pg_catalog.pg_locks
			WHERE locktype='advisory' AND objsubid=1 AND mode='ExclusiveLock' AND granted
			AND database=(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()) LIMIT 64
		)::text FROM pg_advisory_xact_lock_shared($1,hashtext($2)),set_config('jit','off',true)`,
			controlKey, Key(q)).Scan(&t.BusyKeys)
		if err != nil {
			return nil, err
		}
	}
	query := fmt.Sprintf(`WITH authority AS (
 SELECT l.pool,l.session_id FROM %[1]s.control c
 JOIN %[1]s.queue_identity i ON i.scope=$2
 JOIN %[1]s.claim_lanes l ON l.pool=c.pool AND l.session_id=$4 AND l.allocation_id=c.allocation_id
 WHERE c.pool=$1 AND c.kind=$3 FOR SHARE OF c
 )
 UPDATE %[1]s.claim_lanes l SET revision=l.revision+CASE WHEN l.allocation ? 'Protected' THEN 0 ELSE 1 END
 FROM authority a WHERE l.pool=a.pool AND l.session_id=a.session_id
 RETURNING l.revision::text,l.allocation,clock_timestamp(),
 (SELECT data FROM %[1]s.claims WHERE pool=$1 AND session_id=$4 AND request_id=$5),
 EXISTS(SELECT 1 FROM %[1]s.invalidations WHERE pool=$1 AND session_id=$4),
 (SELECT json_agg(data) FROM %[1]s.attempts WHERE pool=$1 AND active AND data#>>'{Execution,ID,Session,ID}'=$6)`, db.Schema)
	var auth, held []byte
	err := tx.QueryRowContext(ctx, query, t.Key, q.Scope, db.Kind, Key(r.Session), r.RequestID, r.Session.ID).Scan(&t.Version, &auth, &t.At, &t.lookup, &t.invalid, &held)
	if errors.Is(err, sql.ErrNoRows) {
		// 换代时旧会话没有投影。共享控制行锁证明本次快照内它已无任何新增许可，
		// 只允许重放或持久化拒绝。与授权安装互斥，重复查证由请求主键仲裁。
		// 当前授权仍在但未拆分的会话必须整池裁决。
		query = fmt.Sprintf(`SELECT clock_timestamp(),(SELECT data FROM %[1]s.claims WHERE pool=$1 AND session_id=$4 AND request_id=$5)
  FROM %[1]s.control c JOIN %[1]s.queue_identity i ON i.scope=$2
  WHERE c.pool=$1 AND c.kind=$3 AND c.allocation_id IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM jsonb_array_elements(NULLIF(c.allocation->'Grants','null'::jsonb)) g WHERE g->'Session'=$4::jsonb
  ) FOR SHARE OF c`, db.Schema)
		err = tx.QueryRowContext(ctx, query, t.Key, q.Scope, db.Kind, Key(r.Session), r.RequestID).Scan(&t.At, &t.lookup)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrWholePool
		}
		if err != nil {
			return nil, err
		}
		t.Revoked = true
		return t, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(auth, &t.Allocation); err != nil {
		return nil, err
	}
	if t.Allocation.Queue == (protocol.QueueRef{}) {
		var lane protectedLane
		if err = json.Unmarshal(auth, &lane); err != nil || lane.Protected <= 0 || lane.Protected > 4095 {
			return nil, ErrScope
		}
		t.Allocation = lane.Single
		t.Mixed = true
		if r.Session.Worker.Source == protocol.Spot {
			t.Protected = lane.Protected
		}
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

// 同一进程的多连接池按队列与来源共享名额。竞价积压不能把常驻请求
// 堵在本地准入队尾；实际分配仍由同一套数据库事务和队首保护决定。
type laneKey struct {
	queue  protocol.QueueRef
	source protocol.Source
	lookup bool
}

var lanes = struct {
	sync.Mutex
	byQueue map[laneKey]*laneGate
}{byQueue: map[laneKey]*laneGate{}}

type laneGate struct {
	running int
	waiting list.List // *laneTicket，按到达顺序唤醒
	pools   map[*sql.DB]*laneLoad
}

type laneLoad struct{ users, running int }

type laneTicket struct {
	ready   chan struct{}
	pool    *sql.DB
	maxOpen int
}

func (key laneKey) peer() laneKey {
	if key.source == protocol.Spot {
		key.source = protocol.Resident
	} else {
		key.source = protocol.Spot
	}
	return key
}

// 同一来源仍跨连接池共享进程上限。仅对明确限制连接数的池细分预算，
// 给领取后随即发生的归属检查、进度、提交及续期留出余量。
// 两种来源都在时按本池在途和排队人数分配，至少各一路。只收缩新发放的名额。
func (g *laneGate) canStart(key laneKey, ticket *laneTicket) bool {
	if key.lookup {
		return g.running < 2
	}
	users := g.running + g.waiting.Len()
	limit := min(8, 2+users/64)
	if key.source == protocol.Spot {
		// 同一队列的竞价领取争用相同候选。池有明确上限时，积压只增加
		// 排队人数，不增加争抢者。多个池仍共享进程内的两路。
		limit = 2
		if ticket.pool == nil {
			limit = min(8, 2+2*(users/128))
		}
	}
	if ticket.pool == nil {
		return g.running < limit
	}
	if g.running >= limit {
		return false
	}
	load := g.pools[ticket.pool]
	budget := min(16, max(1, ticket.maxOpen/4))
	var other *laneLoad
	if peer := lanes.byQueue[key.peer()]; peer != nil {
		other = peer.pools[ticket.pool]
	}
	if other == nil {
		return load.running < budget
	}
	budget = max(2, budget)
	total := load.users + other.users
	// 两边使用同一个常驻份额取整，避免奇数名额重复分配。
	residents := load.users
	if key.source == protocol.Spot {
		residents = other.users
	}
	share := max(1, min(budget-1, (budget*residents+total/2)/total))
	if key.source == protocol.Spot {
		share = budget - share
	}
	return load.running < share
}

// 查证独立保留两路。调用方持有 lanes 锁。
func (g *laneGate) wake(key laneKey) {
	if g.running == 0 && g.waiting.Len() == 0 {
		delete(lanes.byQueue, key)
		return
	}
	for g.waiting.Len() > 0 {
		front := g.waiting.Front()
		ticket := front.Value.(*laneTicket)
		if !g.canStart(key, ticket) {
			return
		}
		g.waiting.Remove(front)
		g.running++
		if ticket.pool != nil {
			g.pools[ticket.pool].running++
		}
		close(ticket.ready)
	}
}

func (db DB) takeLane(ctx context.Context, q laneKey) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ticket := &laneTicket{ready: make(chan struct{})}
	if !q.lookup && db.Conn != nil && (q.source == protocol.Spot || q.source == protocol.Resident) {
		ticket.maxOpen = db.Conn.Stats().MaxOpenConnections
		if ticket.maxOpen > 0 {
			ticket.pool = db.Conn
		}
	}
	lanes.Lock()
	g := lanes.byQueue[q]
	if g == nil {
		g = &laneGate{}
		lanes.byQueue[q] = g
	}
	var load *laneLoad
	if ticket.pool != nil {
		if g.pools == nil {
			g.pools = make(map[*sql.DB]*laneLoad)
		}
		load = g.pools[ticket.pool]
		if load == nil {
			load = &laneLoad{}
			g.pools[ticket.pool] = load
		}
		load.users++
	}
	entry := g.waiting.PushBack(ticket)
	g.wake(q)
	lanes.Unlock()

	// 取消与交接可以同时发生。在锁内区分排队取消和已授出的名额，
	// 并唤醒因本来源占用预算而等待的另一来源。
	release := func() {
		lanes.Lock()
		defer lanes.Unlock()
		select {
		case <-ticket.ready:
			g.running--
			if load != nil {
				load.running--
			}
		default:
			g.waiting.Remove(entry)
		}
		if load != nil {
			load.users--
			if load.users == 0 {
				delete(g.pools, ticket.pool)
			}
			if peer := lanes.byQueue[q.peer()]; peer != nil {
				peer.wake(q.peer())
			}
		}
		g.wake(q)
	}
	select {
	case <-ctx.Done():
	case <-ticket.ready:
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}
