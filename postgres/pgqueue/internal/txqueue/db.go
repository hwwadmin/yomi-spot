package txqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	ErrScope    = errors.New("queue binding mismatch")
	ErrChanged  = errors.New("candidate changed")
	ErrStale    = errors.New("stale execution or allocation")
	ErrConflict = errors.New("different content for the same key")
)

type DB struct {
	pinned          *sql.Conn
	SingleRowFinish bool
	Conn            *sql.DB
	Schema, Kind    string
	Scope           protocol.QueueScope
	Timeout         time.Duration
	Parallel        bool
}

type Tx struct {
	Loading bool
	*sql.Tx
	BusyKeys     string // 本次可重复读快照开始时已被抢占的候选锁键，PostgreSQL bigint[] 文本。
	writing      bool
	Parallel     bool
	Mixed        bool
	HasLanes     bool
	Revoked      bool
	Protected    int
	held         []Attempt
	lookup       []byte
	invalid      bool
	pending      *Job
	started      *Attempt
	locked       *lockedExecution
	Schema, Key  string
	Ref          protocol.QueueRef
	At           time.Time
	Version      string
	Allocation   task.Allocation
	Reservations []task.Reservation
	Progress     []task.ResidentProgress
}

func Key(v any) string { b, _ := json.Marshal(v); return string(b) }

func (t *Tx) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := t.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now.UTC(), err
}

func (t *Tx) Before(ctx context.Context, deadline time.Time) error {
	now, err := t.Now(ctx)
	if err != nil {
		return err
	}
	if !now.Before(deadline) {
		return ErrStale
	}
	return nil
}

// Bind 在同一个事务中读取实际库标识。更新控制行使同池并发写入串行化。
// 不同池独立，读操作使用只读一致快照，不创建控制行。
func (db DB) Bind(ctx context.Context, tx *sql.Tx, q protocol.QueueRef, write bool) (*Tx, error) {
	if q.Scope != db.Scope || q.Pool.Name == "" || q.Pool.Namespace == "" {
		return nil, ErrScope
	}
	if write && db.Kind == "table" && !db.Parallel {
		// 排队中的控制写入优先于新的并行领取，避免持续共享锁饿死撤权和维护。
		if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1,hashtext($2))", controlKey, Key(q)); err != nil {
			return nil, err
		}
	}
	var scope protocol.QueueScope
	if err := tx.QueryRowContext(ctx, "SELECT scope FROM "+db.Schema+".queue_identity").Scan(&scope); err != nil {
		return nil, err
	}
	if scope != q.Scope {
		return nil, ErrScope
	}
	t := &Tx{Tx: tx, Schema: db.Schema, Ref: q, Key: Key(q.Pool), writing: write}
	control := db.Schema + ".control"
	query := "SELECT kind,revision,allocation,reservations,progress FROM " + control + " WHERE pool=$1"
	if write {
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+control+"(pool,kind) VALUES($1,$2) ON CONFLICT DO NOTHING", t.Key, db.Kind); err != nil {
			return nil, err
		}
		query = "UPDATE " + control + " SET revision=revision+1 WHERE pool=$1 RETURNING kind,revision,allocation,reservations,progress"
	}
	var a, r, p []byte
	var kind string
	var version int64
	err := tx.QueryRowContext(ctx, query, t.Key).Scan(&kind, &version, &a, &r, &p)
	if err == nil {
		if kind != db.Kind {
			return nil, ErrScope
		}
		if err = json.Unmarshal(a, &t.Allocation); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(r, &t.Reservations); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(p, &t.Progress); err != nil {
			return nil, err
		}
	} else if write || !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if t.Allocation.Queue != (protocol.QueueRef{}) && t.Allocation.Queue != q {
		return nil, ErrScope
	}
	t.Allocation.Queue = q
	t.Version = strconv.FormatInt(version, 10)
	if write && db.Kind == "table" {
		if err = t.lockLanes(ctx); err != nil {
			return nil, err
		}
	}
	t.At, err = t.Now(ctx)
	return t, err
}

func Retryable(err error) bool {
	if errors.Is(err, ErrChanged) {
		return true
	}
	var state interface{ SQLState() string }
	return errors.As(err, &state) && (state.SQLState() == "40001" || state.SQLState() == "40P01")
}

// 同一进程按数据库生成的队列范围和池排队。多个连接池借同一队列时共享排队次序，
// 不共享连接、鉴权和任何任务数据。
// 跨进程及外部 Tx 仍由数据库控制行和事务隔离裁决。最后一个请求负责移除条目。
type writerKey struct {
	queue  protocol.QueueRef
	claim  bool
	submit bool
}
type writerGate struct {
	token  chan struct{}
	users  int
	shared int
	idle   chan struct{}
}

var writers = struct {
	sync.Mutex
	byPool map[writerKey]*writerGate
}{byPool: make(map[writerKey]*writerGate)}

func (key writerKey) acquire(ctx context.Context) (func(), error) {
	return key.enter(ctx, false)
}

// 领取与授权独占，执行操作可并行。排队先于 BeginTx，避免锁等待后重做过期快照。
func (key writerKey) enter(ctx context.Context, shared bool) (func(), error) {
	writers.Lock()
	g := writers.byPool[key]
	if g == nil {
		g = &writerGate{token: make(chan struct{}, 1)}
		writers.byPool[key] = g
	}
	g.users++
	writers.Unlock()
	drop := func() {
		writers.Lock()
		g.users--
		if g.users == 0 {
			delete(writers.byPool, key)
		}
		writers.Unlock()
	}
	select {
	case g.token <- struct{}{}:
		writers.Lock()
		if shared {
			if g.shared == 0 {
				g.idle = make(chan struct{})
			}
			g.shared++
			writers.Unlock()
			<-g.token
			return func() {
				writers.Lock()
				g.shared--
				if g.shared == 0 {
					close(g.idle)
					g.idle = nil
				}
				writers.Unlock()
				drop()
			}, nil
		}
		idle := g.idle
		writers.Unlock()
		if idle != nil {
			select {
			case <-idle:
			case <-ctx.Done():
				<-g.token
				drop()
				return nil, ctx.Err()
			}
		}
		return func() { <-g.token; drop() }, nil
	case <-ctx.Done():
		drop()
		return nil, ctx.Err()
	}
}

// RunClaim 在取连接前限制并发。共享额度按池串行，独立额度按会话锁定，续租不参与。
func (db DB) RunClaim(ctx context.Context, q protocol.QueueRef, r task.ClaimRequest, cache *atomic.Pointer[task.Allocation], fn func(context.Context, *Tx) error) (Status, error) {
	if r.LookupOnly && !db.Parallel {
		return db.Run(ctx, q, true, fn)
	}
	ctx, cancel := context.WithTimeout(ctx, db.Timeout)
	defer cancel()
	stats := Trace(ctx)
	if db.Parallel {
		start := time.Now()
		release, err := db.takeLane(ctx, laneKey{queue: q, source: r.Session.Worker.Source, lookup: r.LookupOnly})
		stats.Wait += time.Since(start)
		if err != nil {
			return RolledBack, err
		}
		defer release()
		status, err := db.retry(ctx, AllocateLane, func(ctx context.Context, tx *sql.Tx) (bool, error) {
			start := time.Now()
			t, err := db.bindLane(ctx, tx, q, r)
			stats.Bind += time.Since(start)
			if err != nil {
				return false, err
			}
			stats.Parallel, stats.Revoked, stats.Protected = !t.Revoked, t.Revoked, t.Protected
			err = fn(ctx, t)
			return t.Loading, err
		})
		// 整池回退仍占本地名额，避免已排队的过期快照挤占常驻和控制写入。
		if !errors.Is(err, ErrWholePool) {
			return status, err
		}
		stats.Parallel = false
		if stats.Fallback == "" {
			stats.Fallback = "shared_quota"
		}
	}
	start := time.Now()
	release, err := (writerKey{queue: q, claim: true}).acquire(ctx)
	stats.Wait += time.Since(start)
	if err != nil {
		return RolledBack, err
	}
	defer release()
	return db.Transaction(ctx, q, true, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		start := time.Now()
		t, err := db.bindClaim(ctx, tx, q, cache)
		stats.Bind += time.Since(start)
		if err != nil {
			return false, err
		}
		return true, fn(ctx, t)
	})
}

// 同一队列的授权 ID 唯一确定授权内容（BindReview 校验）。每次仍在池锁内
// 比较实际库身份和授权 ID，预留、进展、占用、时钟和本次裁决永不复用。
func (db DB) bindClaim(ctx context.Context, tx *sql.Tx, q protocol.QueueRef, cache *atomic.Pointer[task.Allocation]) (*Tx, error) {
	old := cache.Load()
	if old == nil || old.Queue != q || old.ID.Epoch == 0 {
		t, err := db.Bind(ctx, tx, q, true)
		if err == nil && t.Allocation.ID.Epoch != 0 {
			a := t.Allocation.Clone()
			cache.Store(&a)
		}
		return t, err
	}
	t := &Tx{Tx: tx, Schema: db.Schema, Key: Key(q.Pool), Ref: q, writing: true}
	var a, r, p []byte
	// 已经有执行在提交时不拿着旧快照排队，避免读到已结束的执行后才在业务写入阶段发生 SSI 冲突。
	control := db.Schema + ".control"
	err := tx.QueryRowContext(ctx, "WITH target AS (SELECT pool FROM "+control+" WHERE pool=$1 FOR NO KEY UPDATE NOWAIT) UPDATE "+control+" c SET revision=revision+1 FROM target,"+db.Schema+
		".queue_identity i WHERE c.pool=target.pool AND i.scope=$2 AND c.kind=$3 RETURNING c.revision::text,CASE WHEN c.allocation->'ID'=$4::jsonb THEN NULL ELSE c.allocation END,c.reservations,c.progress,clock_timestamp()", t.Key, q.Scope, db.Kind, Key(old.ID)).Scan(&t.Version, &a, &r, &p, &t.At)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrScope
	}
	if err != nil {
		return nil, lockError(err)
	}
	t.At = t.At.UTC()
	if a == nil {
		t.Allocation = old.Clone()
	} else {
		if err = json.Unmarshal(a, &t.Allocation); err != nil {
			return nil, err
		}
		if t.Allocation.Queue != q {
			return nil, ErrScope
		}
		next := t.Allocation.Clone()
		cache.Store(&next)
	}
	if err = json.Unmarshal(r, &t.Reservations); err != nil {
		return nil, err
	}
	if err = json.Unmarshal(p, &t.Progress); err != nil {
		return nil, err
	}
	if db.Kind == "table" {
		if err = t.lockLanes(ctx); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func (db DB) Run(ctx context.Context, q protocol.QueueRef, write bool, fn func(context.Context, *Tx) error) (Status, error) {
	return db.Transaction(ctx, q, write, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		t, err := db.Bind(ctx, tx, q, write)
		if err != nil {
			return false, err
		}
		return true, fn(ctx, t)
	})
}

// 纯执行记录更新限定为同一任务，持有排他任务锁。续期和提交查证无需共享池锁。
// 默认 Finish、共享分配和管理写入使用 Serializable。独立单行写回须由宿主明确声明。
type Access int

const (
	Observe Access = iota
	RenewLease
	UpdateAttempt
	SubmitResult
	AllocateLane
	FinishRow
	ResolveResult
)

// 只对 SDK 自己的 NOWAIT 语句处理锁忙。业务 SQL 的锁超时按原错误传播。
func lockError(err error) error {
	var state interface{ SQLState() string }
	if errors.As(err, &state) && state.SQLState() == "55P03" {
		return ErrChanged
	}
	return err
}

// 首次校验身份时一并读取执行与任务，限当前事务、当前尝试使用一次。
// Observe 复用同一份快照，但不加行锁。
type lockedExecution struct {
	id                  task.ExecutionID
	job, attempt, token []byte
}

// Execution 只处理已分配的执行。先锁同一个任务，再检查尝试、取消及期限。
// 不修改授权或增加占用。串行化冲突会重新取快照，查证也等待原提交结束。
func (db DB) Execution(ctx context.Context, q protocol.QueueRef, id task.ExecutionID, access Access, fn func(context.Context, *Tx) error) (Status, error) {
	write := access != Observe
	if q.Scope != db.Scope || q.Pool.Namespace == "" || q.Pool.Name == "" || write && (id.TaskID == "" || id.AttemptID == "") {
		return RolledBack, ErrScope
	}
	ctx, cancel := context.WithTimeout(ctx, db.Timeout)
	defer cancel()
	if db.Parallel && !db.SingleRowFinish && access == SubmitResult {
		release, err := (writerKey{queue: q, submit: true}).acquire(ctx)
		if err != nil {
			return RolledBack, err
		}
		defer release()
	}
	// 查证与续租均只需串行访问原任务。控制锁阻塞提交时，查证必须仍能
	// 持有任务行锁核对历史决定，让尚未提交的执行有机会在租期内续租。
	needsControl := write && access != RenewLease && access != ResolveResult
	if needsControl {
		release, err := (writerKey{queue: q}).enter(ctx, true)
		if err != nil {
			return RolledBack, err
		}
		defer release()
	}
	if db.SingleRowFinish && access == SubmitResult {
		access = FinishRow
	}
	return db.retry(ctx, access, func(ctx context.Context, tx *sql.Tx) (bool, error) {
		t := &Tx{Tx: tx, Schema: db.Schema, Ref: q, Key: Key(q.Pool)}
		if db.Parallel && needsControl {
			if err := shared(ctx, tx, q); err != nil {
				return false, err
			}
		}
		// 身份校验和行锁在同一条语句内。只读监听允许控制行尚未创建。
		query := "SELECT clock_timestamp() FROM " + db.Schema + ".queue_identity i LEFT JOIN " + db.Schema + ".control c ON c.pool=$1 WHERE i.scope=$2 AND (c.kind=$3 OR c.kind IS NULL)"
		checkIdentity := query
		args := []any{t.Key, q.Scope, db.Kind}
		dest := []any{&t.At}
		if write || id.TaskID != "" && id.AttemptID != "" {
			t.locked = &lockedExecution{id: id}
			query = "SELECT clock_timestamp(),j.data,a.data,a.token FROM " + db.Schema + ".queue_identity i JOIN " + db.Schema + ".control c ON c.pool=$1 JOIN " + db.Schema + ".jobs j ON j.pool=c.pool AND j.task_id=$4 LEFT JOIN " + db.Schema + ".attempts a ON a.pool=j.pool AND a.task_id=j.task_id AND a.id=$5 WHERE i.scope=$2 AND c.kind=$3"
			if write {
				query += " FOR UPDATE OF j"
			}
			if needsControl {
				// 执行之间共享授权读锁，避免分配快照与执行权的变化交错。
				query += " FOR SHARE OF c"
			}
			args = append(args, id.TaskID, id.AttemptID)
			dest = append(dest, &t.locked.job, &t.locked.attempt, &t.locked.token)
		}
		err := tx.QueryRowContext(ctx, query, args...).Scan(dest...)
		if t.locked != nil && errors.Is(err, sql.ErrNoRows) {
			// 区分缺失任务和队列身份不符。任务不存在时交给执行校验返回失权。
			err = tx.QueryRowContext(ctx, checkIdentity, args[:3]...).Scan(&t.At)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return false, ErrScope
		}
		if err != nil {
			return false, err
		}
		t.At = t.At.UTC()
		return access == SubmitResult || access == FinishRow, fn(ctx, t)
	})
}

// Transaction 共享事务期限和冲突重试。回调返回是否已经进入业务操作。
func (db DB) Transaction(ctx context.Context, q protocol.QueueRef, write bool, fn func(context.Context, *sql.Tx) (bool, error)) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, db.Timeout)
	defer cancel()
	if write {
		release, err := (writerKey{queue: q}).acquire(ctx)
		if err != nil {
			return RolledBack, err
		}
		defer release()
	}
	if write {
		if db.Parallel {
			unlock, err := db.pin(ctx, q)
			if err != nil {
				return RolledBack, err
			}
			defer unlock()
		}
		return db.retry(ctx, SubmitResult, fn)
	}
	return db.retry(ctx, Observe, fn)
}

func (db DB) retry(ctx context.Context, access Access, fn func(context.Context, *sql.Tx) (bool, error)) (Status, error) {
	// 抢同池控制行时，等待者的可串行化快照可能已过期。尚未进入回调的
	// 写冲突单独计数，避免短时间内的领取、续租和提交耗尽业务事务重试额度。
	calls := 0
	for tries := 0; ; tries++ {
		status, err := db.once(ctx, access, func(ctx context.Context, tx *sql.Tx) error {
			called, err := fn(ctx, tx)
			if called {
				calls++
			}
			return err
		})
		if status == Conflict {
			if st, ok := ctx.Value(traceKey{}).(*Stats); ok {
				st.Conflicts++
			}
		}
		if status != Conflict || calls >= 5 {
			return status, err
		}
		// 池锁忙时单次等待不超过 17ms，避免少数进程反复错过短暂的空窗。
		backoff := min(tries, 7)
		if access == AllocateLane && calls == 0 {
			// 首次冲突尚未调用 Load，立即换新快照。持续冲突仍有抖动退避。
			if tries == 0 {
				continue
			}
			// 已释放的候选锁和过期行快照必须重新选取，长退避会占住有限的并发名额。
			backoff = min(backoff, 2)
		} else if calls == 0 && errors.Is(err, ErrChanged) {
			backoff = min(backoff, 4)
		}
		delay := time.Millisecond + time.Duration(rand.Int64N(int64(time.Millisecond<<backoff)))
		select {
		case <-ctx.Done():
			return RolledBack, ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (db DB) once(ctx context.Context, access Access, fn func(context.Context, *sql.Tx) error) (Status, error) {
	level := sql.LevelRepeatableRead
	if access == SubmitResult {
		level = sql.LevelSerializable
	}
	st, _ := ctx.Value(traceKey{}).(*Stats)
	// 控制锁被安装/撤权事务持有时，普通领取、进度和提交都会在库内阻塞。
	// 在借连接前限制这组事务。控制写入已有专属连接，不能重复申请。
	if db.Parallel && db.pinned == nil && access != RenewLease && access != ResolveResult && access != Observe {
		start := time.Now()
		release, err := takeControlSlot(ctx, db.Conn)
		if st != nil {
			st.Wait += time.Since(start)
		}
		if err != nil {
			return RolledBack, err
		}
		if release != nil {
			defer release()
		}
	}
	start := time.Now()
	// 取消时 database/sql 可能已在后台回滚，Tx.Rollback 返回 ErrTxDone
	// 并不表示驱动已经退出。显式借用连接，Close 在事务操作结束后才归还。
	// 已持有会话锁的连接由 pin 负责解锁和归还。
	conn := db.pinned
	if conn == nil {
		var err error
		conn, err = db.Conn.Conn(ctx)
		if err != nil {
			if st != nil {
				st.Begin += time.Since(start)
			}
			return RolledBack, err
		}
		defer conn.Close()
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: level, ReadOnly: access == Observe})
	if st != nil {
		st.Begin += time.Since(start)
	}
	if err != nil {
		return RolledBack, err
	}
	defer tx.Rollback()
	err = fn(ctx, tx)
	if err != nil {
		if Retryable(err) {
			return Conflict, err
		}
		return RolledBack, err
	}
	start = time.Now()
	err = tx.Commit()
	if st != nil {
		st.Commit += time.Since(start)
	}
	if err != nil {
		if Retryable(err) {
			return Conflict, err
		}
		return Uncertain, err
	}
	return Committed, nil
}

func (t *Tx) SaveControl(ctx context.Context, install bool) error {
	r, err := json.Marshal(t.Reservations)
	if err != nil {
		return err
	}
	p, err := json.Marshal(t.Progress)
	if err != nil {
		return err
	}
	if !install {
		_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".control SET reservations=$2,progress=$3 WHERE pool=$1", t.Key, string(r), string(p))
		return err
	}
	a, err := json.Marshal(t.Allocation)
	if err != nil {
		return err
	}
	_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".control SET allocation=$2,reservations=$3,progress=$4 WHERE pool=$1", t.Key, string(a), string(r), string(p))
	return err
}
