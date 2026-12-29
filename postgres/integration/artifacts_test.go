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
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

func TestArtifactWorker(t *testing.T) {
	f := setup(t, true)
	ctx, cancel := context.WithTimeout(f.ctx, 15*time.Second)
	defer cancel()
	_, err := f.b.DB.Exec("ALTER TABLE " + f.name + " ADD COLUMN directory text")
	check(t, err)
	f.routing.Routes = []protocol.Route{{Queue: "reports", Type: artifacts.Export.Type}}
	f.table.Routing = f.routing
	mapping := pgqueue.Mapping[int, artifacts.Result]{Definition: artifacts.Export, Load: f.mapping.Load,
		Finish: func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, out pgqueue.TableResult[artifacts.Result]) (pgqueue.WriteResult, error) {
			res, err := tx.ExecContext(ctx, "UPDATE "+f.name+" SET directory=$3,done=$4,writes=writes+1 WHERE id=$1 AND version=$2 AND NOT done", r.TaskID, r.Version, out.Output.Directory, out.Outcome != task.Retryable)
			if err != nil {
				return "", err
			}
			n, err := res.RowsAffected()
			if n == 0 {
				return pgqueue.Superseded, err
			}
			return pgqueue.Written, err
		}}
	q, err := pgqueue.OpenMappedScheduler(ctx, f.b, f.table, mapping)
	check(t, err)
	e, stop := f.runController("export")
	defer stop()
	_, err = e.ApplyPool(ctx, engine.PoolConfig{Routing: f.routing, Residents: []engine.Resident{{ID: "r", Principal: "local", Capacity: protocol.Capacity{Slots: 1}}}}, engine.PoolDependencies{Queue: q})
	check(t, err)
	work, out := t.TempDir(), t.TempDir()
	ref := f.submit(3001)
	mgr, err := pgqueue.OpenTableManager(ctx, f.b, f.routing.Queue)
	check(t, err)
	// 故意跨过初次租约，验证骨架续期。第一轮在业务处理时取消，第二轮写回两份产物。
	f.b2.LeaseDuration = 2 * time.Second
	started := make(chan struct{})
	handler := artifacts.Handler(out)
	first := true
	binding, err := tableworker.Bind(mapping, func(ctx context.Context, n int) (artifacts.Result, error) {
		if first {
			first = false
			close(started)
			<-ctx.Done()
			return artifacts.Result{}, ctx.Err()
		}
		select {
		case <-time.After(2400 * time.Millisecond):
		case <-ctx.Done():
			return artifacts.Result{}, ctx.Err()
		}
		return handler(ctx, n)
	})
	check(t, err)
	binding.NeedsWorkDir = true
	src, err := tableworker.Open(ctx, f.b2, f.table, binding)
	check(t, err)
	done := make(chan error, 1)
	w := worker.New()
	go func() {
		done <- w.Run(ctx, worker.Bindings{Config: worker.Config{Pool: pool, WorkRoot: work, Source: protocol.Resident, ResidentID: "r", Timing: worker.Timing{HeartbeatInterval: 40 * time.Millisecond, RenewBefore: time.Second}}, Tasks: src, Control: testkit.Local{Control: e, Identity: engine.Identity{Principal: "local"}}})
	}()
	defer func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	change := func(cancel bool) {
		update := func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
			return tx.ExecContext(ctx, "UPDATE "+f.name+" SET version=version+1,done=$1 WHERE id=$2 AND done<>$1", cancel, ref.TaskID)
		}
		var err error
		if cancel {
			_, err = mgr.Cancel(ctx, ref.TaskID, 1, update)
		} else {
			_, err = mgr.Retry(ctx, ref.TaskID, 1, update)
		}
		check(t, err)
	}
	wait := func(want task.Outcome) pgqueue.TableStatus {
		for {
			v, err := mgr.Inspect(ctx, ref.TaskID)
			check(t, err)
			if v.Outcome == want {
				return v
			}
			select {
			case <-ctx.Done():
				t.Fatal(ctx.Err(), v)
			case <-time.After(40 * time.Millisecond):
			}
		}
	}
	change(true)
	wait(task.Canceled)
	change(false)
	v := wait(task.Succeeded)
	if v.Round != 2 || v.Attempts != 1 || v.Progress == nil || v.Progress.Completed != 3001 {
		t.Fatal(v)
	}
	var name string
	var writes int
	check(t, f.b.DB.QueryRow("SELECT directory,writes FROM "+f.name+" WHERE id=$1", ref.TaskID).Scan(&name, &writes))
	if writes != 1 || name == "" {
		t.Fatal(name, writes)
	}
	for _, file := range []string{"summary.txt", "data.csv"} {
		data, err := os.ReadFile(filepath.Join(out, name, file))
		if err != nil || len(data) == 0 {
			t.Fatal(err)
		}
	}
	// 心跳也会创建短暂的读写探测目录。等骨架注销并完成清理后检查整个工作根。
	check(t, w.Shutdown(ctx))
	entries, err := os.ReadDir(work)
	if err != nil || len(entries) > 0 {
		t.Fatal("work directory leaked", entries, err)
	}
}
