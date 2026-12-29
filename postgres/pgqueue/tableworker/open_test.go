package tableworker

import (
	"context"
	"database/sql"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestBinding(t *testing.T) {
	m := pgqueue.Mapping[int, string]{
		Definition: task.Definition[int, string]{Type: protocol.TaskType{Name: "a", InputVersion: "1", OutputVersion: "1"}},
		Load: func(context.Context, *sql.Tx, pgqueue.Row) (int, pgqueue.LoadStatus, error) {
			return 3, pgqueue.Loaded, nil
		},
		Finish: func(_ context.Context, _ *sql.Tx, _ pgqueue.Row, r pgqueue.TableResult[string]) (pgqueue.WriteResult, error) {
			if r.Execution == nil || r.Execution.Attempt != 2 || r.AttemptID != "one" || r.Output != "ok" || r.NextPriority != -3 || r.FailureCount != 1 {
				t.Fatal(r)
			}
			return pgqueue.Written, nil
		}}
	if _, err := Bind(m, nil); err == nil {
		t.Fatal("nil handler")
	}
	b, err := Bind(m, func(ctx context.Context, v int) (string, error) {
		if v != 3 {
			t.Fatal(v)
		}
		return "ok", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, opts := range [][]Options{{{Timeout: -1}}, {{}, {}}} {
		if _, err := OpenSingle(ctx, pgqueue.Binding{}, pgqueue.Table{}, m, func(context.Context, int) (string, error) { return "", nil }, opts...); err != errBinding {
			t.Fatal(err)
		}
	}
	raw, status, err := b.mapping.Load(ctx, nil, pgqueue.Row{})
	if err != nil || status != pgqueue.Loaded {
		t.Fatal(err, status)
	}
	out, err := b.handle(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	_, err = b.mapping.Finish(ctx, nil, pgqueue.Row{}, pgqueue.TableResult[[]byte]{Execution: &pgqueue.ExecutionInfo{Attempt: 2}, Outcome: task.Succeeded, Output: out, AttemptID: "one", NextPriority: -3, FailureCount: 1})
	if err != nil {
		t.Fatal(err)
	}
}
