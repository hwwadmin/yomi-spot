package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

var pool = protocol.Pool{Namespace: "test", Name: "cpu"}
var def = task.Definition[int, int]{Type: protocol.TaskType{Name: "square", InputVersion: "1", OutputVersion: "1"}}
var route = protocol.Route{Type: def.Type, Queue: "jobs"}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func connect(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("YOMI_SPOT_TEST_DSN")
	if dsn == "" {
		t.Skip("set YOMI_SPOT_TEST_DSN to an isolated PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	check(t, err)
	t.Cleanup(func() { db.Close() })
	check(t, db.PingContext(t.Context()))
	return db
}
func schema(t *testing.T, db *sql.DB) string {
	name := "spot_test_" + strings.ToLower(protocol.NewID())
	if _, err := db.Exec("CREATE SCHEMA " + name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, err := db.Exec("DROP SCHEMA " + name + " CASCADE"); check(t, err) })
	return name
}

type fixture struct {
	t       *testing.T
	ctx     context.Context
	b, b2   pgqueue.Binding
	state   pgstate.Config
	routing task.Routing
	q       task.Scheduler
	p       pgqueue.Producer[int, int]
	table   pgqueue.Table
	mapping pgqueue.Mapping[int, int]
	name    string
	refs    map[int]task.Reference
}

func setup(t *testing.T, mapped bool) *fixture {
	db := connect(t)
	f := &fixture{t: t, ctx: t.Context(), refs: map[int]task.Reference{}}
	f.b = pgqueue.Binding{DB: db, Schema: schema(t, db)}
	f.b2 = f.b
	f.b2.DB = connect(t)
	f.state = pgstate.Config{DB: db, Schema: schema(t, db)}
	check(t, pgstate.Migrate(f.ctx, f.state))
	check(t, pgqueue.Migrate(f.ctx, f.b))
	scope, err := pgqueue.Scope(f.ctx, f.b)
	check(t, err)
	f.routing = task.Routing{Queue: protocol.QueueRef{Pool: pool, Scope: scope}, Routes: []protocol.Route{route}}
	if !mapped {
		f.q, err = pgqueue.OpenScheduler(f.ctx, f.b)
		check(t, err)
		f.p, err = pgqueue.OpenProducer(f.ctx, pgqueue.ProducerConfig{Binding: f.b, Routing: f.routing}, def)
		check(t, err)
		return f
	}
	f.name = f.b.Schema + ".orders"
	_, err = db.Exec("CREATE TABLE " + f.name + `(id text PRIMARY KEY,version int DEFAULT 1,n int,answer int,done bool default false,deadline timestamptz,eligible bool default true,attempt text,cause text,writes int default 0,failures int default 0)`)
	check(t, err)
	f.table = pgqueue.Table{Routing: f.routing, List: func(context.Context, protocol.QueueRef) (pgqueue.CandidateQuery, error) {
		return pgqueue.CandidateQuery{SQL: "SELECT id AS task_id,version::text FROM " + f.name + " WHERE done=$1", Args: []any{false}}, nil
	}}
	f.mapping = pgqueue.Mapping[int, int]{Definition: def, Load: func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) (int, pgqueue.LoadStatus, error) {
		var n int
		err := tx.QueryRowContext(ctx, "SELECT n FROM "+f.name+" WHERE id=$1 AND version=$2 AND NOT done FOR UPDATE", r.TaskID, r.Version).Scan(&n)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, pgqueue.RowChanged, nil
		}
		if n < 0 {
			return 0, pgqueue.InvalidRow, nil
		}
		return n, pgqueue.Loaded, err
	}, Finish: func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[int]) (pgqueue.WriteResult, error) {
		res, err := tx.ExecContext(ctx, "UPDATE "+f.name+" SET answer=$3,done=$4,attempt=$5,cause=$6,writes=writes+1,failures=$7 WHERE id=$1 AND version=$2 AND NOT done", r.TaskID, r.Version, out.Output, out.Outcome != task.Retryable, out.AttemptID, out.Cause, out.FailureCount)
		if err != nil {
			return "", err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return pgqueue.Superseded, nil
		}
		return pgqueue.Written, nil
	}}
	f.scheduler()
	return f
}

func (f *fixture) scheduler() {
	fin, err := pgqueue.BindFinalizer(f.mapping)
	check(f.t, err)
	f.q, err = pgqueue.OpenTableScheduler(f.ctx, f.b, f.table, fin)
	check(f.t, err)
}
func (f *fixture) source(b pgqueue.Binding, h worker.Handler[int, int]) pgqueue.TableSource {
	if f.p != nil {
		s, err := pgqueue.OpenWorker(f.ctx, b)
		check(f.t, err)
		return s
	}
	if h == nil {
		h = func(_ context.Context, v int) (int, error) { return v * v, nil }
	}
	binding, err := tableworker.Bind(f.mapping, h)
	check(f.t, err)
	s, err := tableworker.Open(f.ctx, b, f.table, binding)
	check(f.t, err)
	return s
}
func (f *fixture) submit(n int) task.Reference {
	key := fmt.Sprintf("T%04d", n)
	ref := task.Reference{Queue: f.routing.Queue, TaskID: key}
	var err error
	if f.p != nil {
		ref, err = f.p.Submit(f.ctx, task.Request[int]{DedupKey: key, Input: n})
	} else {
		_, err = f.b.DB.Exec("INSERT INTO "+f.name+"(id,n) VALUES($1,$2)", key, n)
	}
	check(f.t, err)
	f.refs[n] = ref
	return ref
}
func (f *fixture) session(id string, kind protocol.Source) protocol.Session {
	return protocol.Session{Worker: protocol.WorkerID{Pool: pool, ID: id, Source: kind}, Scope: f.routing.Queue.Scope, Generation: 1, ID: id, BootID: id}
}
func (f *fixture) allocation(rev uint64, slots int, sessions ...protocol.Session) task.Allocation {
	a := task.Allocation{Queue: f.routing.Queue, ID: protocol.AllocationID{Epoch: 1, Revision: rev}, RetryDelays: []time.Duration{time.Second, 2 * time.Second}}
	for _, s := range sessions {
		if s.Worker.Source == protocol.Spot {
			a.SpotQuota += slots
		}
		a.Grants = append(a.Grants, task.Grant{Session: s, Version: a.ID, CommandVersion: rev, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Slots: slots, Routes: []protocol.Route{route}}, Quota: slots, ExpiresAt: time.Now().UTC().Add(time.Minute)}})
	}
	return a
}
func (f *fixture) install(a task.Allocation) {
	r := task.AdmissionRequest{Allocation: a}
	r.Review = task.BindReview(r, time.Now().Add(time.Minute), time.Second)
	got, err := f.q.Admission.ApplyAdmission(f.ctx, r)
	check(f.t, err)
	if got.ID != a.ID {
		f.t.Fatal("wrong allocation receipt")
	}
}
func request(g task.Grant) task.ClaimRequest {
	r := task.ClaimRequest{Authority: task.Authority{Session: g.Session, CommandVersion: g.CommandVersion, GrantVersion: g.Version, ValidUntil: g.Allowance.ExpiresAt, Mode: protocol.AtomicReservation}, RequestID: protocol.NewID(), Routes: []protocol.Route{route}}
	r.Decide = task.BindClaim(r, time.Second)
	return r
}
func (f *fixture) assertResult(n, writes, failures int) {
	f.t.Helper()
	if f.p != nil {
		s, err := f.p.Query(f.ctx, f.refs[n])
		check(f.t, err)
		if s.Phase != task.Terminal || s.Outcome != task.Succeeded || s.Output != n*n || s.FailureCount != failures || s.Attempts != writes {
			f.t.Fatalf("task %d status %+v", n, s)
		}
	} else {
		var answer, count, bad int
		check(f.t, f.b.DB.QueryRow("SELECT answer,writes,failures FROM "+f.name+" WHERE id=$1 AND done", f.refs[n].TaskID).Scan(&answer, &count, &bad))
		if answer != n*n || count != writes || bad != failures {
			f.t.Fatal("task "+strconv.Itoa(n), answer, count, bad)
		}
	}
}
func both(t *testing.T, fn func(*fixture)) {
	for _, mapped := range []bool{false, true} {
		name := "standard"
		if mapped {
			name = "table"
		}
		t.Run(name, func(t *testing.T) { fn(setup(t, mapped)) })
	}
}
