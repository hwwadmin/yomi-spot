package integration

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/postgres/examples/embedded"
	"github.com/hwwadmin/yomi-spot/postgres/examples/embedded/host"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgstate"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestEmbeddedExport(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	db := connect(t)
	b := pgqueue.Binding{DB: db, Schema: schema(t, db)}
	state := pgstate.Config{DB: db, Schema: schema(t, db)}
	check(t, pgstate.Migrate(ctx, state))
	check(t, pgqueue.Migrate(ctx, b))
	_, err := db.ExecContext(ctx, "CREATE TABLE "+b.Schema+".exports (id text PRIMARY KEY, revision int NOT NULL DEFAULT 1, row_count int NOT NULL, priority int NOT NULL DEFAULT 0, ready_at timestamptz DEFAULT now(), status text DEFAULT 'pending',directory text)")
	check(t, err)
	table, _, err := embedded.Queue(ctx, b)
	check(t, err)
	check(t, pgqueue.Preflight(ctx, b, table))
	mgr, err := pgqueue.OpenTableManager(ctx, b, table.Routing.Queue)
	check(t, err)
	end := make(chan error, 1)
	// 测试专用回环 HTTPS。实际宿主应从已认证的客户端证书或应用身份取得 principal。
	identity := func(*http.Request) (engine.Identity, error) { return engine.Identity{Principal: "demo"}, nil }
	cfg := engine.Config{ControllerID: "demo", Timing: engine.Timing{ReconcileInterval: 100 * time.Millisecond}}
	pool := engine.PoolConfig{Residents: []engine.Resident{{ID: "base", Principal: "demo", Capacity: protocol.Capacity{Slots: 1}}}}
	controller, h, err := host.Start(ctx, pghost.Config{Queue: b, State: state, Engine: cfg, Pool: pool}, identity)
	check(t, err)
	defer controller.Close()
	server := httptest.NewTLSServer(h)
	defer server.Close()
	work, out := t.TempDir(), t.TempDir()
	wb := b
	wb.DB = connect(t)
	wc := worker.Config{Source: protocol.Resident, ResidentID: "base", WorkRoot: work, Timing: worker.Timing{HeartbeatInterval: 50 * time.Millisecond}}
	w := worker.New()
	bindings, err := embedded.WorkerBindings(ctx, wb, wc, nil, server.URL, server.Client(), out)
	check(t, err)
	go func() { end <- w.Run(ctx, bindings) }()
	_, err = db.ExecContext(ctx, "INSERT INTO "+b.Schema+".exports(id,row_count) VALUES('first',25)")
	check(t, err)
	for {
		v, err := mgr.Inspect(ctx, "first")
		check(t, err)
		if v.Outcome == task.Succeeded {
			break
		}
		select {
		case err := <-end:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	var dir string
	check(t, db.QueryRowContext(ctx, "SELECT directory FROM "+b.Schema+".exports WHERE id='first' AND status='succeeded'").Scan(&dir))
	data, err := os.ReadFile(filepath.Join(out, dir, "summary.txt"))
	check(t, err)
	if string(data) != "rows=25\n" {
		t.Fatal("unexpected result")
	}
	check(t, w.Shutdown(ctx))
	check(t, <-end)
	stop()
	if !errors.Is(controller.Wait(), context.Canceled) {
		t.Fatal("controller did not stop")
	}
}
