package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func generation(n uint64) state.Session {
	key := fmt.Sprintf("boot-%d", n)
	return state.Session{ID: protocol.Session{Worker: protocol.WorkerID{Pool: pool, Source: protocol.Resident, ID: "r"}, Scope: "q", BootID: key, ID: key, Generation: n}, RequestedIntent: protocol.Run}
}

func TestIncrementalUpgrade(t *testing.T) {
	db, ctx := connect(t), t.Context()
	name := schema(t, db)
	cfg := pgstate.Config{DB: db, Schema: name}
	_, err := db.Exec("CREATE TABLE " + name + ".state_migrations(version text PRIMARY KEY,installed_at timestamptz DEFAULT now())")
	check(t, err)
	for _, file := range []string{"001_pools.sql", "002_events.sql"} {
		script, err := os.ReadFile("../pgstate/migrations/" + file)
		check(t, err)
		_, err = db.Exec(strings.ReplaceAll(string(script), "@schema@", name))
		check(t, err)
		_, err = db.Exec("INSERT INTO "+name+".state_migrations(version) VALUES ($1)", "migrations/"+file)
		check(t, err)
	}
	if _, err := pgstate.Open(ctx, cfg); err == nil {
		t.Fatal("accepted old schema")
	}
	at := time.Unix(1700000000, 0).UTC()
	a, b, c := generation(1), generation(2), generation(3)
	a.DepartedAt = at
	c.RequestedIntent = protocol.Pause
	legacy := state.Snapshot{Pool: pool, QueueScope: "q", QueueOperationID: "binding", Pause: state.Pause{Scaling: true}, LastCommitID: "commit", ResidentMaintenance: map[string]bool{"r": true},
		Nodes:      []state.Node{{Owner: provider.Owner{Pool: pool, NodeID: "z"}}, {Owner: provider.Owner{Pool: pool, NodeID: "a"}}},
		Operations: []state.Operation{{ID: "create", NodeID: "a"}}, Purchases: []state.Purchase{{OperationID: "create", At: at}},
		Sessions: []state.Session{a, b, c}, Notifications: []state.Notification{{ID: "pending", Session: b.ID}}}
	data, err := json.Marshal(legacy)
	check(t, err)
	_, err = db.Exec("INSERT INTO "+name+".pools(namespace,pool,revision,epoch,expires_at,snapshot) VALUES($1,$2,17,6,clock_timestamp()+interval '1 minute',$3)", pool.Namespace, pool.Name, string(data))
	check(t, err)
	if err = pgstate.Migrate(ctx, cfg); err == nil {
		t.Fatal("migrated under live controller")
	}
	// 迁移和版本登记应一并回滚，旧列仍可用。
	_, err = db.Exec("UPDATE " + name + ".pools SET expires_at=clock_timestamp() WHERE snapshot IS NOT NULL")
	check(t, err)
	for range 2 {
		check(t, pgstate.Migrate(ctx, cfg))
	}
	store, err := pgstate.Open(ctx, cfg)
	check(t, err)
	snap, err := store.Read(ctx, pool)
	check(t, err)
	legacy.Revision, legacy.LatestResidentOnly, legacy.Sessions = 17, true, []state.Session{c}
	if !reflect.DeepEqual(snap, legacy) {
		t.Fatalf("migration mismatch: got %+v want %+v", snap, legacy)
	}
	archive := store.(state.SessionArchive)
	first, err := archive.ArchivedSessions(ctx, pool, 0, 1)
	check(t, err)
	if first.Next == 0 || len(first.Rows) != 1 || first.Rows[0].Session != b || first.Rows[0].ArchivedAt.IsZero() {
		t.Fatal(first)
	}
	second, err := archive.ArchivedSessions(ctx, pool, first.Next, 1)
	check(t, err)
	if second.Next != 0 || len(second.Rows) != 1 || second.Rows[0].Session != a {
		t.Fatal(second)
	}
	other := pool
	other.Namespace = "other"
	empty, err := archive.ArchivedSessions(ctx, other, 0, 10)
	check(t, err)
	if len(empty.Rows) > 0 {
		t.Fatal("cross-namespace history")
	}
	w := a.ID.Worker
	used, err := archive.ResidentBootUsed(ctx, w, a.ID.BootID)
	check(t, err)
	if !used {
		t.Fatal("migrated boot missing")
	}
	w.Pool = other
	used, err = archive.ResidentBootUsed(ctx, w, a.ID.BootID)
	check(t, err)
	if used {
		t.Fatal("cross-namespace boot")
	}
	l, err := store.Acquire(ctx, pool, "next", time.Minute)
	check(t, err)
	if l.Epoch != 7 {
		t.Fatal("lost lease epoch", l)
	}
	_, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: 17, Sessions: []state.Session{a}})
	if !errors.Is(err, pgstate.ErrConflict) {
		t.Fatal("rewrote archive", err)
	}
	// 绕过引擎，验证存储层也禁止用旧 BootID 在另一队列登记新一代。
	replay := generation(4)
	replay.ID.BootID, replay.ID.Scope = a.ID.BootID, "new"
	move := &state.QueueChange{From: "q", To: "new", OperationID: "switch"}
	if _, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: 17, QueueChange: move, Sessions: []state.Session{replay}}); err == nil {
		t.Fatal("reused boot after queue switch")
	}
	snap, err = store.Read(ctx, pool)
	check(t, err)
	if !reflect.DeepEqual(snap, legacy) {
		t.Fatal("failed replay changed snapshot", snap)
	}
}

func TestIncrementalWriteSetAndRollback(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	store, err := pgstate.Open(ctx, f.state)
	check(t, err)
	l, err := store.Acquire(ctx, pool, "writer", time.Minute)
	check(t, err)
	node := state.Node{Owner: provider.Owner{Pool: pool, NodeID: "one", CreateOperationID: "op"}, Phase: state.Creating}
	at := time.Now().UTC().Add(-3 * time.Hour)
	spot := generation(1)
	spot.ID.Worker.Source, spot.ID.Worker.ID = protocol.Spot, "one"
	spot.InvalidatedAt = at
	note := state.Notification{Session: spot.ID, ID: "reclaim"}
	seed := state.Change{Lease: l, QueueChange: &state.QueueChange{To: "q", OperationID: "bind"},
		Sessions: []state.Session{generation(1), spot}, Nodes: []state.Node{node}, Operations: []state.Operation{{ID: "op", NodeID: "one", Kind: state.Create}},
		Notifications: []state.Notification{note}, Purchases: []state.Purchase{{OperationID: "op", At: at}}, ResidentMaintenance: map[string]bool{"r": true}}
	rev, err := store.Commit(ctx, seed)
	check(t, err)
	// xmin 直接证明仅改池开关时没有重写任何明细，单节点更新只触及该记录。
	versions := func() map[string]string {
		rows, err := f.state.DB.Query("SELECT kind||id::text,xmin::text FROM " + f.state.Schema + ".pool_records")
		check(t, err)
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var k, v string
			check(t, rows.Scan(&k, &v))
			out[k] = v
		}
		check(t, rows.Err())
		return out
	}
	before := versions()
	if len(before) != 7 {
		t.Fatal(before)
	}
	rev, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: rev, Pause: &state.Pause{Claims: true}})
	check(t, err)
	if !reflect.DeepEqual(before, versions()) {
		t.Fatal("pause rewrote details")
	}
	resident := generation(1)
	resident.CommandVersion = 2
	rev, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: rev, Sessions: []state.Session{resident}})
	check(t, err)
	updated := versions()
	for k, v := range before {
		if (updated[k] != v) != (strings.HasPrefix(k, "session") && strings.Contains(k, "resident")) {
			t.Fatal("unexpected session write", k)
		}
	}
	before = updated
	ended := node
	ended.Phase, ended.EndedAt = state.Ended, at
	rev, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: rev, Nodes: []state.Node{node, ended}})
	check(t, err)
	after := versions()
	for k, v := range before {
		if (after[k] != v) != strings.HasPrefix(k, "node") {
			t.Fatal("unexpected write", k)
		}
	}
	cut := time.Now().Add(-time.Hour)
	rev, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: rev, PruneEndedBefore: cut})
	check(t, err)
	if !reflect.DeepEqual(after, versions()) {
		t.Fatal("pending recovery pruned")
	}
	note.DeliveredAt = time.Now().UTC()
	rev, err = store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: rev, Notifications: []state.Notification{note}, Purchases: []state.Purchase{{OperationID: "op", At: note.DeliveredAt}}})
	check(t, err)
	prune := state.Change{Lease: l, ExpectedRevision: rev, CommitID: "prune", PruneEndedBefore: cut, ResidentMaintenance: map[string]bool{"r": false}, Sessions: []state.Session{generation(2), generation(3)}}
	prune.Events = []state.Event{{ID: "invalid", At: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}}
	if _, err = store.Commit(ctx, prune); err == nil {
		t.Fatal("invalid event accepted")
	}
	cur, err := store.Read(ctx, pool)
	check(t, err)
	archive := store.(state.SessionArchive)
	h, err := archive.ArchivedSessions(ctx, pool, 0, 10)
	check(t, err)
	if len(h.Rows) != 0 || cur.Revision != rev || len(cur.Nodes) != 1 || len(cur.Sessions) != 2 || !cur.ResidentMaintenance["r"] || !cur.Purchases[0].At.Equal(at) {
		t.Fatal("partial change", cur, h)
	}
	prune.Events = nil
	rev, err = store.Commit(ctx, prune)
	check(t, err)
	cur, err = store.Read(ctx, pool)
	check(t, err)
	h, err = archive.ArchivedSessions(ctx, pool, 0, 10)
	check(t, err)
	if cur.Revision != rev || cur.LastCommitID != "prune" || len(cur.Nodes)+len(cur.Operations)+len(cur.Purchases)+len(cur.Notifications)+len(cur.ResidentMaintenance) != 0 || len(cur.Sessions) != 1 || cur.Sessions[0] != generation(3) || len(h.Rows) != 3 {
		t.Fatal(cur, h)
	}
}

func TestIncrementalReadDuringReplacement(t *testing.T) {
	db, ctx := connect(t), t.Context()
	cfg := pgstate.Config{DB: db, Schema: schema(t, db)}
	check(t, pgstate.Migrate(ctx, cfg))
	store, err := pgstate.Open(ctx, cfg)
	check(t, err)
	l, err := store.Acquire(ctx, pool, "writer", time.Minute)
	check(t, err)
	_, err = store.Commit(ctx, state.Change{Lease: l, CommitID: "v1", QueueChange: &state.QueueChange{To: "q", OperationID: "bind"}, Sessions: []state.Session{generation(1)}})
	check(t, err)
	// 每次提交都替换上一代。读到旧修订或新修订都合法，不能混读或同时返回两代。
	const last = 32
	done := make(chan error, 1)
	go func() {
		for n := uint64(2); n <= last; n++ {
			_, err := store.Commit(ctx, state.Change{Lease: l, ExpectedRevision: n - 1, CommitID: fmt.Sprintf("v%d", n), Sessions: []state.Session{generation(n)}})
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	for range 64 {
		s, err := store.Read(ctx, pool)
		if err != nil || s.LastCommitID != fmt.Sprintf("v%d", s.Revision) || len(s.Sessions) != 1 || s.Sessions[0] != generation(s.Revision) {
			t.Errorf("inconsistent revision %+v: %v", s, err)
			break
		}
	}
	check(t, <-done)
	page, err := store.(state.SessionArchive).ArchivedSessions(ctx, pool, 0, last)
	check(t, err)
	if len(page.Rows) != last-1 || page.Next != 0 {
		t.Fatal("lost archived sessions", page)
	}
}

type oldSessionBusy struct {
	task.OccupancyReader
	old protocol.Session
}

func (b oldSessionBusy) Active(ctx context.Context, s protocol.Session) ([]task.ExecutionID, error) {
	if s == b.old {
		return []task.ExecutionID{{Session: s, TaskID: "old-task"}}, nil
	}
	return b.OccupancyReader.Active(ctx, s)
}

func TestResidentArchiveAcrossTakeoverAndSwitch(t *testing.T) {
	f := setup(t, false)
	ctx := f.ctx
	cfg := engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "app", Capacity: protocol.Capacity{Slots: 1}}}}
	deps := engine.PoolDependencies{Queue: f.q}
	e, stop := f.runController("first")
	_, err := e.ApplyPool(ctx, cfg, deps)
	check(t, err)
	who := engine.Identity{Principal: "app"}
	reg := protocol.Registration{Pool: pool, Source: protocol.Resident, ResidentID: "r", BootID: "one", Versions: protocol.Versions{Min: 1, Max: 1}, Offer: protocol.Offer{Slots: 1, Types: []protocol.TaskType{def.Type}}, Claims: f.source(f.b2, nil).Capabilities(), HeartbeatInterval: time.Second}
	first, err := e.Register(ctx, who, reg)
	check(t, err)
	reg.BootID = "two"
	second, err := e.Register(ctx, who, reg)
	check(t, err)
	check(t, e.SetIntent(ctx, engine.Target{Pool: pool}, protocol.Pause))
	stop()
	e, stop = f.runController("second")
	_, err = e.ApplyPool(ctx, cfg, deps)
	check(t, err)
	reg.BootID = "one"
	if _, err = e.Register(ctx, who, reg); err == nil {
		t.Fatal("reused archived boot")
	}
	reg.BootID = "three"
	reg.Previous = &first.Session
	if _, err = e.Register(ctx, who, reg); err == nil {
		t.Fatal("recovered archived session")
	}
	reg.Previous = &second.Session
	third, err := e.Register(ctx, who, reg)
	check(t, err)
	if third.Session.Generation != 3 || third.Command.Intent != protocol.Pause {
		t.Fatal(third)
	}
	check(t, e.Leave(ctx, who, protocol.Departure{Session: third.Session, Sequence: 1}))
	stop()
	e, _ = f.runController("switch")
	deps.Queue.Occupancy = oldSessionBusy{f.q.Occupancy, first.Session}
	_, err = e.ApplyPool(ctx, cfg, deps)
	check(t, err)
	next := setup(t, false)
	v, err := e.Inspect(ctx, pool)
	check(t, err)
	w := engine.QueueSwitch{OperationID: "move", From: f.routing.Queue, To: next.routing.Queue, ExpectedRevision: v.Revision, SubmissionsClosed: true, ClaimsStopped: true, CheckedAt: time.Now(), ValidUntil: time.Now().Add(time.Minute), Drained: &engine.QueueBacklog{Complete: true}}
	switchQueue := func() error {
		_, err := e.SwitchQueue(ctx, engine.PoolConfig{Routing: next.routing}, engine.PoolDependencies{Queue: next.q}, w)
		return err
	}
	if switchQueue() == nil {
		t.Fatal("ignored archived execution")
	}
	_, err = e.ApplyPool(ctx, cfg, engine.PoolDependencies{Queue: f.q})
	check(t, err)
	check(t, switchQueue())
}
