package integration

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestMigrationFromFirstVersion(t *testing.T) {
	db := connect(t)
	ctx := t.Context()
	for _, component := range []string{"state", "queue"} {
		s := schema(t, db)
		first := "001_pools.sql"
		if component == "queue" {
			first = "001_queue.sql"
		}
		script, err := os.ReadFile("../pg" + component + "/migrations/" + first)
		check(t, err)
		table := s + "." + component + "_migrations"
		_, err = db.Exec("CREATE TABLE " + table + " (version text PRIMARY KEY,installed_at timestamptz DEFAULT now());" + strings.ReplaceAll(string(script), "@schema@", s))
		check(t, err)
		_, err = db.Exec("INSERT INTO "+table+"(version) VALUES ($1)", "migrations/"+first)
		check(t, err)
		if component == "queue" {
			b := pgqueue.Binding{DB: db, Schema: s}
			scope, err := pgqueue.Scope(ctx, b)
			check(t, err)
			_, err = db.Exec("INSERT INTO " + s + `.jobs(pool,task_id,data,terminal,output) VALUES
 ('pool','expiring','{"ResultRetention":1,"ResultUntil":"2020-01-01T00:00:00Z"}',true,'a'),
 ('pool','permanent','{"ResultRetention":0,"ResultUntil":"0001-01-01T00:00:00Z"}',true,'b')`)
			check(t, err)
			for range 2 {
				check(t, pgqueue.Migrate(ctx, b))
			}
			var retained, expiring int
			check(t, db.QueryRow("SELECT count(output), count(*) FILTER(WHERE result_expires_at<'2021-01-01' AND task_id='expiring') FROM "+s+".jobs WHERE task_id='expiring' OR result_expires_at IS NULL").Scan(&retained, &expiring))
			if retained != 2 || expiring != 1 {
				t.Fatal("result expiry migration", retained, expiring)
			}
			after, err := pgqueue.Scope(ctx, b)
			check(t, err)
			if scope != after {
				t.Fatal("identity changed during upgrade")
			}
		} else {
			c := pgstate.Config{DB: db, Schema: s}
			_, err = db.Exec("INSERT INTO "+s+".pools(namespace,pool,revision) VALUES($1,$2,7)", pool.Namespace, pool.Name)
			check(t, err)
			for range 2 {
				check(t, pgstate.Migrate(ctx, c))
			}
			store, err := pgstate.Open(ctx, c)
			check(t, err)
			got, err := store.Read(ctx, pool)
			check(t, err)
			if got.Revision != 7 {
				t.Fatal(got)
			}
		}
	}
}

func TestControllerFencing(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	s1, err := pgstate.Open(ctx, f.state)
	check(t, err)
	other := f.state
	other.DB = f.b2.DB
	s2, err := pgstate.Open(ctx, other)
	check(t, err)
	l1, err := s1.Acquire(ctx, pool, "first", time.Minute)
	check(t, err)
	if _, err = s2.Acquire(ctx, pool, "other", time.Minute); !errors.Is(err, pgstate.ErrConflict) {
		t.Fatal(err)
	}
	owner := provider.Owner{Pool: pool, NodeID: "node", CreateOperationID: "create"}
	node := state.Node{Owner: owner, Phase: state.Creating, ReservedSlots: 2}
	session := f.session("node", protocol.Spot)
	change := state.Change{Lease: l1, QueueChange: &state.QueueChange{OperationID: "bind", To: session.Scope}, Nodes: []state.Node{node}, Operations: []state.Operation{{ID: "create", Kind: state.Create, NodeID: "node"}}, Sessions: []state.Session{{ID: session}}}
	rev, err := s1.Commit(ctx, change)
	check(t, err)
	if _, err = s1.Commit(ctx, change); !errors.Is(err, pgstate.ErrConflict) {
		t.Fatal("stale revision")
	}
	got, err := s2.Read(ctx, pool)
	check(t, err)
	if len(got.Nodes) != 1 || len(got.Operations) != 1 || got.Revision != rev {
		t.Fatal("non-atomic registration")
	}
	_, err = s1.Renew(ctx, l1, 25*time.Millisecond)
	check(t, err)
	_, err = f.b2.DB.Exec("SELECT pg_sleep(0.05)")
	check(t, err)
	l2, err := s2.Acquire(ctx, pool, "other", time.Minute)
	check(t, err)
	if l2.Epoch <= l1.Epoch {
		t.Fatal("epoch not advanced")
	}
	if _, err = s1.Renew(ctx, l1, time.Minute); err == nil {
		t.Fatal("revived stale lease")
	}
	node.Phase = state.Ended
	change = state.Change{Lease: l1, ExpectedRevision: rev, Nodes: []state.Node{node}, Notifications: []state.Notification{{ID: "reclaim", Session: session}}}
	if _, err = s1.Commit(ctx, change); !errors.Is(err, pgstate.ErrConflict) {
		t.Fatal("stale writer")
	}
	change.Lease = l2
	change.Events = []state.Event{{ID: "bad", At: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}}
	if _, err = s2.Commit(ctx, change); err == nil {
		t.Fatal("bad event accepted")
	}
	got, err = s1.Read(ctx, pool)
	check(t, err)
	if got.Nodes[0].Phase != state.Creating || len(got.Notifications) != 0 || got.Revision != rev {
		t.Fatal("partial state change")
	}
	change.Events = []state.Event{{ID: "event", At: time.Now()}}
	_, err = s2.Commit(ctx, change)
	check(t, err)
	got, err = s1.Read(ctx, pool)
	check(t, err)
	if got.Nodes[0].Phase != state.Ended || len(got.Notifications) != 1 {
		t.Fatal("end and notification separated")
	}
	check(t, s2.Release(ctx, l2))
}

func TestSwitchAndVersionCheck(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	e, stop := f.runController("one")
	cfg := engine.PoolConfig{Routing: f.routing}
	dep := engine.PoolDependencies{Queue: f.q}
	_, err := e.ApplyPool(ctx, cfg, dep)
	check(t, err)
	v2 := route
	v2.Type.InputVersion = "2"
	expanded := cfg
	expanded.Routing.Routes = []protocol.Route{route, v2}
	_, err = e.ApplyPool(ctx, expanded, dep)
	check(t, err)
	if _, err = e.ApplyPool(ctx, cfg, dep); err == nil {
		t.Fatal("missing release evidence")
	}
	dep.ReleaseCheck = &deploy.Compatibility{Queue: f.routing.Queue, Allowed: []protocol.TaskType{v2.Type}, CheckedAt: time.Now(), ValidUntil: time.Now().Add(time.Minute)}
	if _, err = e.ApplyPool(ctx, cfg, dep); err == nil {
		t.Fatal("still allowed version removed")
	}
	dep.ReleaseCheck.Allowed = []protocol.TaskType{route.Type}
	producer, err := pgqueue.OpenProducer(ctx, pgqueue.ProducerConfig{Binding: f.b, Routing: expanded.Routing}, task.Definition[int, int]{Type: v2.Type})
	check(t, err)
	ref, err := producer.Submit(ctx, task.Request[int]{DedupKey: "deferred", AvailableAt: time.Now().Add(time.Hour)})
	check(t, err)
	if _, err = e.ApplyPool(ctx, cfg, dep); err == nil {
		t.Fatal("delayed v2 task stranded")
	}
	_, err = producer.Cancel(ctx, ref)
	check(t, err)
	_, err = e.ApplyPool(ctx, cfg, dep)
	check(t, err)
	next := setup(t, false)
	target := engine.PoolConfig{Routing: next.routing}
	nextDeps := engine.PoolDependencies{Queue: next.q}
	if _, err = e.ApplyPool(ctx, target, nextDeps); err == nil {
		t.Fatal("cross scope apply")
	}
	v, err := e.Inspect(ctx, pool)
	check(t, err)
	w := engine.QueueSwitch{OperationID: "switch", From: f.routing.Queue, To: next.routing.Queue, ExpectedRevision: v.Revision, SubmissionsClosed: true, ClaimsStopped: true, CheckedAt: time.Now(), ValidUntil: time.Now().Add(time.Minute), Drained: &engine.QueueBacklog{Complete: true}}
	ref, err = f.p.Submit(ctx, task.Request[int]{DedupKey: "old", AvailableAt: time.Now().Add(time.Hour)})
	check(t, err)
	if _, err = e.SwitchQueue(ctx, target, nextDeps, w); err == nil {
		t.Fatal("fake drain")
	}
	_, err = f.p.Cancel(ctx, ref)
	check(t, err)
	if _, err = e.SwitchQueue(ctx, target, dep, w); err == nil {
		t.Fatal("wrong target db")
	}
	for range 2 {
		ret, err := e.SwitchQueue(ctx, target, nextDeps, w)
		check(t, err)
		select {
		case <-ret.Done:
		default:
			t.Fatal("dependency not retired")
		}
	}
	stop()
	e, _ = f.runController("two")
	if _, err = e.ApplyPool(ctx, cfg, dep); err == nil {
		t.Fatal("scope lost after restart")
	}
	_, err = e.ApplyPool(ctx, target, nextDeps)
	check(t, err)
	v, err = e.Inspect(ctx, pool)
	check(t, err)
	if v.QueueOperationID != "switch" || v.QueueScope != w.To.Scope {
		t.Fatal("lost switch ID")
	}
}

type lostCloud struct {
	testkit.Cloud
	complete bool
}

func (c *lostCloud) Create(ctx context.Context, r provider.CreateRequest) (provider.Result, error) {
	_, _ = c.Cloud.Create(ctx, r)
	return provider.Result{Status: provider.Uncertain}, errors.New("lost response")
}
func (c *lostCloud) Discover(ctx context.Context, r provider.Filter) (provider.Inventory, error) {
	if !c.complete {
		return provider.Inventory{}, nil
	}
	return c.Cloud.Discover(ctx, r)
}

func TestRestartDuringUnknownCreate(t *testing.T) {
	f := setup(t, false)
	e, stop := f.runController("first")
	cloud := &lostCloud{}
	f.mixed(e, cloud, false)
	f.submit(1)
	f.until(e, "unconfirmed", func(v engine.PoolView) bool {
		return len(v.Nodes) == 1 && v.Nodes[0].Instance == nil && len(v.Blockers) > 0
	})
	stop()
	cloud.complete = true
	e, _ = f.runController("second")
	f.mixed(e, cloud, false)
	v := f.until(e, "discovered", func(v engine.PoolView) bool { return len(v.Nodes) > 0 && v.Nodes[0].Instance != nil })
	if v.Nodes[0].Phase != state.Deploying || cloud.Creates.Load() != 1 {
		t.Fatal("recreated an existing node")
	}
}
