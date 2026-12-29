package integration

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/examples/artifacts"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/postgres/examples/embedded/mapping"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

// 文件已经写出时注入一次写回失败。重提前业务版本变化，只有新版本可以发布目录和审计行。
func TestArtifactPublicationAfterRevisionChange(t *testing.T) {
	f := setup(t, true)
	ctx, stop := context.WithTimeout(f.ctx, 15*time.Second)
	defer stop()
	name := f.b.Schema + ".exports"
	_, err := f.b.DB.Exec("CREATE TABLE " + name + " (id text PRIMARY KEY,revision int,row_count int,priority int DEFAULT 0,ready_at timestamptz DEFAULT now(),status text DEFAULT 'pending',directory text); CREATE TABLE " + name + "_audit(directory text PRIMARY KEY); INSERT INTO " + name + "(id,revision,row_count) VALUES('abc',1,10)")
	check(t, err)
	table, m, err := mapping.Queue(ctx, f.b)
	check(t, err)
	q, err := pgqueue.OpenTableScheduler(ctx, f.b, table)
	check(t, err)
	e, closeController := f.runController("publication")
	defer closeController()
	_, err = e.ApplyPool(ctx, engine.PoolConfig{Routing: table.Routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}, engine.PoolDependencies{Queue: q})
	check(t, err)
	original := m.Finish
	first := make(chan string, 1)
	allow := make(chan struct{})
	injected := false
	m.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[artifacts.Result]) (pgqueue.WriteResult, error) {
		if out.Outcome != task.Succeeded {
			return "", errors.New("unexpected handler failure")
		}
		if r.Version == "1" && injected {
			select {
			case <-allow:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+name+"_audit VALUES ($1)", out.Output.Directory); err != nil {
			return "", err
		}
		if !injected {
			injected = true
			first <- out.Output.Directory
			return "", errors.New("injected failure")
		}
		return original(ctx, tx, r, out)
	}
	root := t.TempDir()
	out := filepath.Join(root, "published")
	check(t, os.Mkdir(out, 0700))
	src, err := tableworker.OpenSingle(ctx, f.b2, table, m, artifacts.Handler(out), tableworker.Options{NeedsWorkDir: true})
	check(t, err)
	w := worker.New()
	done := make(chan error, 1)
	go func() {
		done <- w.Run(ctx, worker.Bindings{Config: worker.Config{Pool: table.Routing.Queue.Pool, Source: protocol.Resident, ResidentID: "r", WorkRoot: root, Timing: worker.Timing{HeartbeatInterval: 40 * time.Millisecond}}, Tasks: src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local"}}})
	}()
	var orphan string
	select {
	case orphan = <-first:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = f.b.DB.ExecContext(ctx, "UPDATE "+name+" SET revision=2,row_count=20 WHERE id='abc' AND directory IS NULL")
	check(t, err)
	close(allow)
	var accepted string
	for {
		err = f.b.DB.QueryRowContext(ctx, "SELECT directory FROM "+name+" WHERE status='succeeded'").Scan(&accepted)
		if err == nil {
			break
		}
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		select {
		case err := <-done:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	check(t, w.Shutdown(ctx))
	check(t, <-done)
	var audit int
	check(t, f.b.DB.QueryRow("SELECT count(*) FROM "+name+"_audit").Scan(&audit))
	var only string
	check(t, f.b.DB.QueryRow("SELECT directory FROM "+name+"_audit").Scan(&only))
	if orphan == accepted || only != accepted || audit != 1 {
		t.Fatal(orphan, accepted, only, audit)
	}
	for dir, want := range map[string]string{orphan: "rows=10\n", accepted: "rows=20\n"} {
		data, err := os.ReadFile(filepath.Join(out, dir, "summary.txt"))
		check(t, err)
		if string(data) != want {
			t.Fatal(string(data))
		}
	}
}
