package pgqueue

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type producer[I, O any] struct {
	db    txqueue.DB
	cfg   ProducerConfig
	def   task.Definition[I, O]
	route protocol.Route
}

func OpenProducer[I, O any](ctx context.Context, c ProducerConfig, d task.Definition[I, O]) (Producer[I, O], error) {
	if c.ResultRetention < 0 || c.DedupRetention < 0 || c.MaxInputBytes < 0 || c.MaxOutputBytes < 0 {
		return nil, errInvalid
	}
	db, err := openDB(ctx, c.Binding, "standard")
	if err != nil {
		return nil, err
	}
	routes, err := routesFor(c.Routing, db.Scope)
	if err != nil {
		return nil, err
	}
	if routes[d.Type].Queue == "" {
		return nil, errInvalid
	}
	return &producer[I, O]{db, c, d, routes[d.Type]}, nil
}

func (p *producer[I, O]) Queue() protocol.QueueRef { return p.cfg.Routing.Queue }

func (p *producer[I, O]) Submit(ctx context.Context, r task.Request[I]) (ref task.Reference, err error) {
	input, err := p.encode(r)
	if err != nil {
		return ref, err
	}
	_, err = p.db.Run(ctx, p.Queue(), true, func(ctx context.Context, t *txqueue.Tx) error {
		var e error
		ref, e = p.enqueue(ctx, t, r, input)
		return e
	})
	if err != nil {
		return task.Reference{}, err
	}
	return ref, nil
}

func (p *producer[I, O]) SubmitTx(ctx context.Context, tx *sql.Tx, r task.Request[I]) (task.Reference, error) {
	if tx == nil {
		return task.Reference{}, errInvalid
	}
	input, err := p.encode(r)
	if err != nil {
		return task.Reference{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.db.Timeout)
	defer cancel()
	t, err := p.db.Bind(ctx, tx, p.Queue(), true)
	if err != nil {
		return task.Reference{}, err
	}
	return p.enqueue(ctx, t, r, input)
}

func (p *producer[I, O]) encode(r task.Request[I]) ([]byte, error) {
	if r.DedupKey == "" {
		return nil, errInvalid
	}
	input, err := task.Encode(p.def.Input, r.Input)
	if err != nil {
		return nil, err
	}
	if p.cfg.MaxInputBytes > 0 && int64(len(input)) > p.cfg.MaxInputBytes {
		return nil, errInvalid
	}
	return input, nil
}

func (p *producer[I, O]) enqueue(ctx context.Context, t *txqueue.Tx, r task.Request[I], input []byte) (task.Reference, error) {
	var zero task.Reference
	key := txqueue.Key([]string{p.def.Type.Name, r.DedupKey})
	fingerprint := txqueue.Key([]string{p.def.Type.InputVersion, digest(input)})
	jobs := t.Schema + ".jobs"
	var id string
	err := t.QueryRowContext(ctx, "SELECT task_id FROM "+jobs+" WHERE pool=$1 AND dedup=$2", t.Key, key).Scan(&id)
	if err == nil {
		old, err := t.Job(ctx, id)
		if err != nil {
			return zero, err
		}
		if old.DedupUntil.IsZero() || t.At.Before(old.DedupUntil) {
			if old.InputID != fingerprint {
				return zero, ErrConflict
			}
			return old.Reference, nil
		}
		if _, err = t.ExecContext(ctx, "UPDATE "+jobs+" SET dedup=NULL WHERE pool=$1 AND task_id=$2", t.Key, id); err != nil {
			return zero, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return zero, err
	}
	ref := task.Reference{Queue: t.Ref, TaskID: protocol.NewID()}
	j := txqueue.Job{Route: p.route, ReadyAt: r.AvailableAt.UTC(), Deadline: r.Deadline.UTC(), DedupKey: r.DedupKey, InputID: fingerprint, ResultRetention: p.cfg.ResultRetention, DedupRetention: p.cfg.DedupRetention, MaxOutputBytes: p.cfg.MaxOutputBytes}
	j.Reference = ref
	if j.ReadyAt.IsZero() {
		j.ReadyAt = t.At
	}
	if !j.Deadline.IsZero() && (!t.At.Before(j.Deadline) || !j.ReadyAt.Before(j.Deadline)) {
		complete(&j, t.At, task.Failed, task.DeadlineExceeded, "")
	}
	if err = t.SaveJob(ctx, j); err != nil {
		return zero, err
	}
	if _, err = t.ExecContext(ctx, "UPDATE "+jobs+" SET dedup=$3,input=$4 WHERE pool=$1 AND task_id=$2", t.Key, ref.TaskID, key, input); err != nil {
		return zero, err
	}
	return ref, nil
}

func (p *producer[I, O]) Query(ctx context.Context, ref task.Reference) (out task.Status[O], err error) {
	if ref.Queue != p.Queue() {
		return out, txqueue.ErrScope
	}
	var data []byte
	_, err = p.db.Run(ctx, ref.Queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		j, err := t.Job(ctx, ref.TaskID)
		if err != nil {
			return err
		}
		if j.Route.Type.Name != p.def.Type.Name {
			return txqueue.ErrScope
		}
		out = task.Status[O]{Reference: ref, Type: j.Route.Type, Phase: task.Pending, Attempts: j.Attempts, FailureCount: j.FailureCount, Progress: j.Progress, RetryAt: j.RetryAt, ResultState: task.ResultUnavailable, UpdatedAt: j.UpdatedAt}
		switch {
		case j.Terminal != nil:
			out.Phase, out.Outcome, out.Cause, out.ReasonCode = task.Terminal, j.Terminal.Outcome, j.Terminal.Cause, j.Terminal.ReasonCode
			if out.Outcome != task.Succeeded {
				return nil
			}
			if !j.ResultUntil.IsZero() && !t.At.Before(j.ResultUntil) {
				out.ResultState = task.ResultExpired
				return nil
			}
			if j.Route.Type != p.def.Type {
				out.ResultState = task.ResultIncompatible
				return nil
			}
			out.ResultState = task.ResultAvailable
			return t.QueryRowContext(ctx, "SELECT output FROM "+t.Schema+".jobs WHERE pool=$1 AND task_id=$2", t.Key, ref.TaskID).Scan(&data)
		case j.Cancel:
			out.Phase = task.CancelPending
		case j.ActiveID != "":
			out.Phase = task.Running
		}
		return nil
	})
	if err == nil && out.ResultState == task.ResultAvailable {
		v, e := task.Decode(p.def.Output, data)
		if e != nil {
			out.ResultState = task.ResultIncompatible
		} else {
			out.Output = v
		}
	}
	return
}

func (p *producer[I, O]) Wait(ctx context.Context, ref task.Reference) (task.Status[O], error) {
	for delay := 10 * time.Millisecond; ; delay = min(time.Second, 2*delay) {
		status, err := p.Query(ctx, ref)
		if err != nil || status.Phase == task.Terminal {
			return status, err
		}
		select {
		case <-ctx.Done():
			return status, ctx.Err()
		case <-time.After(delay):
		}
	}
}
func (p *producer[I, O]) Cancel(ctx context.Context, ref task.Reference) (task.CancelResult, error) {
	if ref.Queue != p.Queue() {
		return task.CancelUnknown, txqueue.ErrScope
	}
	result := task.CancelUnknown
	_, err := p.db.Run(ctx, ref.Queue, true, func(ctx context.Context, t *txqueue.Tx) error {
		j, err := t.Job(ctx, ref.TaskID)
		if err != nil {
			return err
		}
		if j.Route.Type.Name != p.def.Type.Name {
			return txqueue.ErrScope
		}
		if j.Terminal != nil {
			result = task.CancelAlreadyTerminal
			return nil
		}
		result = task.CancelAccepted
		j.Cancel = true
		if j.ActiveID == "" {
			complete(&j, t.At, task.Canceled, "", "")
		}
		return t.SaveJob(ctx, j)
	})
	if err != nil {
		return task.CancelUnknown, err
	}
	return result, nil
}
