package pgqueue

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/postgres/internal/pgutil"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

//go:embed migrations/*.sql
var migrations embed.FS

var (
	ErrConflict = txqueue.ErrConflict
	errInvalid  = errors.New("invalid queue binding or task contract")
)

func Migrate(ctx context.Context, b Binding) error {
	schema, err := pgutil.Schema(b.Schema, "spot_queue")
	if err != nil {
		return err
	}
	return pgutil.Migrate(ctx, b.DB, schema, "queue", migrations)
}

func Scope(ctx context.Context, b Binding) (protocol.QueueScope, error) {
	db, err := openDB(ctx, b, "")
	return db.Scope, err
}

func openDB(ctx context.Context, b Binding, kind string) (txqueue.DB, error) {
	schema, err := pgutil.Schema(b.Schema, "spot_queue")
	if err != nil || b.DB == nil || b.TransactionTimeout < 0 || b.LeaseDuration < 0 || b.SampleValidity < 0 {
		return txqueue.DB{}, errInvalid
	}
	if b.TransactionTimeout == 0 {
		b.TransactionTimeout = 5 * time.Second
	}
	db := txqueue.DB{Conn: b.DB, Schema: schema, Timeout: b.TransactionTimeout, Kind: kind}
	ctx, cancel := context.WithTimeout(ctx, db.Timeout)
	defer cancel()
	if err = b.DB.QueryRowContext(ctx, "SELECT scope FROM "+schema+".queue_identity").Scan(&db.Scope); err != nil {
		return db, err
	}
	if db.Scope == "" {
		return db, errInvalid
	}
	return db, nil
}

type queue struct {
	columns        atomic.Pointer[candidateColumns]
	lastAllocation atomic.Pointer[task.Allocation]
	db             txqueue.DB
	lease, valid   time.Duration
	table          *Table
	routes         map[protocol.TaskType]protocol.Route
	mappings       map[protocol.TaskType]Mapping[[]byte, []byte]
	finalizers     map[protocol.TaskType]Finalizer
}

func routesFor(r task.Routing, scope protocol.QueueScope) (map[protocol.TaskType]protocol.Route, error) {
	if r.Queue.Scope != scope || r.Queue.Pool.Name == "" || r.Queue.Pool.Namespace == "" || len(r.Routes) == 0 {
		return nil, txqueue.ErrScope
	}
	routes := map[protocol.TaskType]protocol.Route{}
	for _, v := range r.Routes {
		if !matching.ValidRoute(v) || routes[v.Type].Queue != "" {
			return nil, errInvalid
		}
		routes[v.Type] = v
	}
	return routes, nil
}

func open(ctx context.Context, b Binding, table *Table) (*queue, error) {
	kind := "standard"
	if table != nil {
		kind = "table"
	}
	db, err := openDB(ctx, b, kind)
	if err != nil {
		return nil, err
	}
	q := &queue{db: db, lease: b.LeaseDuration, valid: b.SampleValidity, table: table}
	if q.lease == 0 {
		q.lease = DefaultLeaseDuration
	}
	if q.valid == 0 {
		q.valid = DefaultSampleValidity
	}
	if table != nil {
		if table.RetryPriorityStep < 0 || table.List == nil || table.ParallelClaims && (!table.UniqueCandidates || len(table.Routing.Routes) != 1) {
			return nil, errInvalid
		}
		q.db.Parallel = table.ParallelClaims
		q.db.SingleRowFinish = table.SingleRowFinish
		table.Routing.Routes = slices.Clone(table.Routing.Routes)
		q.routes, err = routesFor(table.Routing, db.Scope)
		if err != nil {
			return nil, err
		}
	}
	return q, nil
}

func (q *queue) run(ctx context.Context, ref protocol.QueueRef, write bool, fn func(context.Context, *txqueue.Tx) error) (txqueue.Status, error) {
	if q.table != nil && q.table.Routing.Queue != ref {
		return txqueue.RolledBack, txqueue.ErrScope
	}
	return q.db.Run(ctx, ref, write, fn)
}
func (q *queue) execution(ctx context.Context, id task.ExecutionID, access txqueue.Access, fn func(context.Context, *txqueue.Tx) error) (txqueue.Status, error) {
	ref := sessionRef(id.Session)
	if q.table != nil && q.table.Routing.Queue != ref {
		return txqueue.RolledBack, txqueue.ErrScope
	}
	return q.db.Execution(ctx, ref, id, access, fn)
}
func (q *queue) Scope() protocol.QueueScope { return q.db.Scope }
func (q *queue) scheduler() task.Scheduler {
	return task.Scheduler{UsesRetryPlan: true, Demand: q, Admission: q, Occupancy: q, Recovery: q, Maintenance: q, Compatibility: q}
}
func OpenScheduler(ctx context.Context, b Binding) (task.Scheduler, error) {
	q, err := open(ctx, b, nil)
	if err != nil {
		return task.Scheduler{}, err
	}
	return q.scheduler(), nil
}

type executor struct{ q *queue }

func (e *executor) Capabilities() protocol.ClaimCapabilities {
	return protocol.ClaimCapabilities{Scope: e.q.Scope(), Modes: []protocol.ClaimMode{protocol.SingleSource, protocol.AtomicReservation}}
}
func OpenWorker(ctx context.Context, b Binding) (Source, error) {
	q, err := open(ctx, b, nil)
	if err != nil {
		return nil, err
	}
	return &executor{q}, nil
}

func BindFinalizer[I, O any](m Mapping[I, O]) (Finalizer, error) {
	typ := m.Definition.Type
	if m.Finish == nil || typ.Name == "" || typ.InputVersion == "" || typ.OutputVersion == "" {
		return Finalizer{}, errInvalid
	}
	return Finalizer{typ: m.Definition.Type, expire: func(ctx context.Context, tx *sql.Tx, row Row, n int) (WriteResult, error) {
		return m.Finish(ctx, tx, row, TableResult[O]{FailureCount: n, Outcome: task.Failed, Cause: task.DeadlineExceeded})
	}}, nil
}

// OpenMappedScheduler 复用单类型的业务映射。未提供 Finish 时只允许无截止时间的候选。
func OpenMappedScheduler[I, O any](ctx context.Context, b Binding, table Table, m Mapping[I, O]) (task.Scheduler, error) {
	if len(table.Routing.Routes) != 1 || table.Routing.Routes[0].Type != m.Definition.Type {
		return task.Scheduler{}, errInvalid
	}
	if m.Finish == nil {
		return OpenTableScheduler(ctx, b, table)
	}
	f, err := BindFinalizer(m)
	if err != nil {
		return task.Scheduler{}, err
	}
	return OpenTableScheduler(ctx, b, table, f)
}

// OpenTableScheduler 未提供终结绑定时，查询不得投影非空 deadline。
func OpenTableScheduler(ctx context.Context, b Binding, table Table, finalizers ...Finalizer) (task.Scheduler, error) {
	q, err := open(ctx, b, &table)
	if err != nil {
		return task.Scheduler{}, err
	}
	q.finalizers = map[protocol.TaskType]Finalizer{}
	for _, f := range finalizers {
		if f.expire == nil || q.routes[f.typ].Queue == "" || q.finalizers[f.typ].expire != nil {
			return task.Scheduler{}, errInvalid
		}
		q.finalizers[f.typ] = f
	}
	if len(finalizers) > 0 && len(q.routes) != len(q.finalizers) {
		return task.Scheduler{}, errInvalid
	}
	return q.scheduler(), nil
}

// TableSource 是 tableworker 装配所需的执行能力。
type TableSource = Source

// OpenTableWorker 供 tableworker.Open 绑定已完成类型检查的映射。
func OpenTableWorker(ctx context.Context, b Binding, table Table, bindings []Mapping[[]byte, []byte]) (TableSource, error) {
	q, err := open(ctx, b, &table)
	if err != nil {
		return nil, err
	}
	if len(bindings) == 0 {
		return nil, errInvalid
	}
	q.mappings = map[protocol.TaskType]Mapping[[]byte, []byte]{}
	for _, m := range bindings {
		typ := m.Definition.Type
		if m.Load == nil || m.Finish == nil || q.routes[typ].Queue == "" || q.mappings[typ].Load != nil {
			return nil, errInvalid
		}
		q.mappings[typ] = m
	}
	return &executor{q}, nil
}
func sessionRef(s protocol.Session) protocol.QueueRef {
	return protocol.QueueRef{Scope: s.Scope, Pool: s.Worker.Pool}
}
