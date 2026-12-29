package worker

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var number = task.Definition[int, int]{Type: protocol.TaskType{Name: "n", InputVersion: "1", OutputVersion: "1"}}

func TestBindAndCleanup(t *testing.T) {
	var path string
	b := Bind(number, func(ctx context.Context, v int) (int, error) {
		x := ctx.(ExecutionContext).Execution()
		if x.TaskID != "t" || x.Logger == nil || x.Report != nil {
			t.Error(x)
		}
		path = x.WorkDir
		if _, err := os.Stat(path); err != nil {
			t.Error(err)
		}
		return v * 2, nil
	})
	b.NeedsWorkDir = true
	x := task.Execution{ID: task.ExecutionID{TaskID: "t", AttemptID: "one"}}
	got := b.invoke(context.Background(), t.TempDir(), x, []byte("21"), nil, nil)
	if got.Outcome != task.Succeeded || string(got.Output) != "42" {
		t.Fatal(got)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("work directory left behind")
	}
}

func TestHandlerFailures(t *testing.T) {
	ctx := context.Background()
	x := task.Execution{}
	bad := Bind(number, func(context.Context, int) (int, error) { panic("sensitive") })
	if got := bad.invoke(ctx, "", x, []byte("!"), nil, nil); got.Cause != task.InvalidInput || got.Outcome != task.Failed {
		t.Fatal(got)
	}
	if got := bad.invoke(ctx, "", x, []byte("0"), nil, nil); got.ReasonCode != "handler_panic" || got.Outcome != task.Retryable {
		t.Fatal(got)
	}
	failing := Bind(number, func(context.Context, int) (int, error) { return 0, errors.New("secret") })
	failing.Classify = func(error) Failure { return Failure{Code: "not_found"} }
	if got := failing.invoke(ctx, "", x, []byte("1"), nil, nil); got.Outcome != task.Failed || got.ReasonCode != "not_found" {
		t.Fatal(got)
	}
	out := Bind(task.Definition[int, chan int]{Type: number.Type}, func(context.Context, int) (chan int, error) { return make(chan int), nil })
	if got := out.invoke(ctx, "", x, []byte("1"), nil, nil); got.Outcome != task.Failed || got.Cause != task.InvalidOutput {
		t.Fatal(got)
	}
}

type bound struct {
	task.TaskSource
	binding Binding
}

func (b bound) Handlers() []Binding { return []Binding{b.binding} }

type unused struct{ Control }

func TestPrepareFailureAndBoundSource(t *testing.T) {
	cleanups := 0
	b := Bind(number, func(_ context.Context, x int) (int, error) { return x, nil })
	cfg := Bindings{Control: unused{}, Tasks: bound{binding: b},
		Config: Config{Pool: protocol.Pool{Namespace: "local", Name: "n"}, ResidentID: "r", Source: protocol.Resident},
		Module: Module{Prepare: func(context.Context) error { return errors.New("secret") }, Cleanup: func(context.Context) error { cleanups++; return nil }}}
	w := New()
	cfg.Handlers = []Binding{b}
	if err := w.Run(context.Background(), cfg); err == nil || cleanups != 0 {
		t.Fatal("duplicate binding")
	}
	cfg.Handlers = nil
	if err := w.Run(context.Background(), cfg); err == nil || strings.Contains(err.Error(), "secret") || cleanups != 1 {
		t.Fatal(err, cleanups)
	}
}
