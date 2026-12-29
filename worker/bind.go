package worker

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker/internal/execution"
)

// ErrResourceUnavailable 表示本机暂时无法承接任务。骨架停领、归还，等待健康复查。
var ErrResourceUnavailable = errors.New("worker resource unavailable")

// ErrProgressUnavailable 表示续租或状态复核期间暂不可报告进度。
var ErrProgressUnavailable = execution.ErrProgressUnavailable

var errInput = errors.New("invalid task input")
var errOutput = errors.New("invalid task output")

// Bind 把同一份任务声明和类型化处理器绑定到 Worker。
func Bind[I, O any](d task.Definition[I, O], handle Handler[I, O]) Binding {
	b := Binding{Type: d.Type}
	if handle == nil {
		return b
	}
	b.Handle = func(ctx context.Context, raw []byte) ([]byte, error) {
		input, err := task.Decode(d.Input, raw)
		if err != nil {
			return nil, errInput
		}
		output, err := handle(ctx, input)
		if err != nil {
			return nil, err
		}
		data, err := task.Encode(d.Output, output)
		if err != nil {
			return nil, errOutput
		}
		return data, nil
	}
	return b
}

type executionContext struct {
	context.Context
	info Execution
}

func (c executionContext) Execution() Execution { return c.info }

func (b Binding) invoke(ctx context.Context, root string, x task.Execution, input []byte, report func(context.Context, task.Progress) error, events chan<- Event) (out task.Completion) {
	out = task.Completion{Execution: x, Outcome: task.Retryable}
	defer func() {
		if recover() != nil {
			out = task.Completion{Execution: x, Outcome: task.Retryable, ReasonCode: "handler_panic"}
		}
	}()
	if b.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, b.Timeout)
		defer cancel()
	}
	info := Execution{WorkerID: x.ID.Session.Worker, Attempt: x.Attempt, TaskID: x.ID.TaskID, DedupKey: x.DedupKey, AttemptID: x.ID.AttemptID, Logger: slog.Default().With("attempt", x.ID.AttemptID), Report: report}
	if b.NeedsWorkDir {
		dir, err := os.MkdirTemp(root, "attempt-")
		if err != nil {
			emit(events, "workdir_unavailable", x, "")
			out.Outcome = execution.ReturnForCapacity
			return
		}
		defer func() {
			if os.RemoveAll(dir) != nil {
				emit(events, "workdir_cleanup_failed", x, "")
			}
		}()
		info.WorkDir = dir
	}
	data, err := b.Handle(executionContext{context.WithValue(ctx, executionKey{}, info), info}, input)
	switch {
	case errors.Is(err, errInput):
		out.Outcome, out.Cause = task.Failed, task.InvalidInput
	case errors.Is(err, errOutput):
		out.Outcome, out.Cause = task.Failed, task.InvalidOutput
	case ctx.Err() != nil:
		out.ReasonCode = "handler_canceled"
	case err == nil:
		out.Outcome, out.Output = task.Succeeded, data
	case errors.Is(err, ErrResourceUnavailable):
		out.Outcome = execution.ReturnForCapacity
	case b.Classify != nil:
		f := b.Classify(err)
		if !f.Retryable {
			out.Outcome = task.Failed
		}
		out.ReasonCode = f.Code
	default:
		out.ReasonCode = "handler_error"
	}
	return
}
