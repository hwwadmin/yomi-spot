package tableworker

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

var errBinding = errors.New("invalid table worker binding")

func Bind[I, O any](m pgqueue.Mapping[I, O], h worker.Handler[I, O]) (Binding, error) {
	typ := m.Definition.Type
	if m.Load == nil || m.Finish == nil || h == nil || typ.Name == "" || typ.InputVersion == "" || typ.OutputVersion == "" {
		return Binding{}, errBinding
	}
	var b Binding
	b.handle = worker.Bind(m.Definition, h).Handle
	b.mapping.Definition.Type = m.Definition.Type
	b.mapping.Load = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row) ([]byte, pgqueue.LoadStatus, error) {
		input, status, err := m.Load(ctx, tx, r)
		if err != nil || status != pgqueue.Loaded {
			return nil, status, err
		}
		data, err := task.Encode(m.Definition.Input, input)
		if err != nil {
			return nil, pgqueue.InvalidRow, nil
		}
		return data, status, nil
	}
	b.mapping.Finish = func(ctx context.Context, tx *sql.Tx, r pgqueue.Row, result pgqueue.TableResult[[]byte]) (pgqueue.WriteResult, error) {
		typed := pgqueue.TableResult[O]{AttemptID: result.AttemptID, Execution: result.Execution, HandlerOutcome: result.HandlerOutcome, Outcome: result.Outcome, Cause: result.Cause, FailureCount: result.FailureCount, RetryAt: result.RetryAt, NextPriority: result.NextPriority, ReasonCode: result.ReasonCode}
		if result.Outcome == task.Succeeded {
			out, err := task.Decode(m.Definition.Output, result.Output)
			if err != nil {
				return "", errBinding
			}
			typed.Output = out
		}
		return m.Finish(ctx, tx, r, typed)
	}
	return b, nil
}

type source struct {
	pgqueue.TableSource
	handlers []worker.Binding
}

func (s *source) Handlers() []worker.Binding { return slices.Clone(s.handlers) }

func Open(ctx context.Context, db pgqueue.Binding, table pgqueue.Table, first Binding, rest ...Binding) (Source, error) {
	var mappings []pgqueue.Mapping[[]byte, []byte]
	var handlers []worker.Binding
	for _, b := range append([]Binding{first}, rest...) {
		if b.Timeout < 0 || b.handle == nil {
			return nil, errBinding
		}
		mappings = append(mappings, b.mapping)
		handlers = append(handlers, worker.Binding{Type: b.mapping.Definition.Type, Handle: b.handle, Timeout: b.Timeout, Classify: b.Classify, NeedsWorkDir: b.NeedsWorkDir})
	}
	src, err := pgqueue.OpenTableWorker(ctx, db, table, mappings)
	if err != nil {
		return nil, err
	}
	return &source{src, handlers}, nil
}

// OpenSingle 绑定一种任务和处理器。可选传入一份执行配置，省略时使用骨架默认值。
func OpenSingle[I, O any](ctx context.Context, db pgqueue.Binding, table pgqueue.Table, m pgqueue.Mapping[I, O], h worker.Handler[I, O], opts ...Options) (Source, error) {
	binding, err := Bind(m, h)
	if err != nil {
		return nil, err
	}
	if len(opts) > 1 {
		return nil, errBinding
	}
	if len(opts) == 1 {
		binding.Options = opts[0]
	}
	return Open(ctx, db, table, binding)
}

// BindWorker 同时安装任务源和处理器，从表绑定继承池。保留宿主控制通道和运行参数。
func BindWorker[I, O any](ctx context.Context, b worker.Bindings, db pgqueue.Binding, table pgqueue.Table, m pgqueue.Mapping[I, O], h worker.Handler[I, O], opts ...Options) (worker.Bindings, error) {
	pool := table.Routing.Queue.Pool
	if b.Tasks != nil || len(b.Handlers) != 0 || b.Control == nil || b.Config.Pool != (protocol.Pool{}) && b.Config.Pool != pool {
		return worker.Bindings{}, errBinding
	}
	src, err := OpenSingle(ctx, db, table, m, h, opts...)
	if err != nil {
		return worker.Bindings{}, err
	}
	b.Config.Pool, b.Tasks = pool, src
	return b, nil
}
