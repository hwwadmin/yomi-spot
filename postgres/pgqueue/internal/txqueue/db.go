package txqueue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	ErrScope    = errors.New("queue binding mismatch")
	ErrChanged  = errors.New("candidate changed")
	ErrStale    = errors.New("stale execution or allocation")
	ErrConflict = errors.New("different content for the same key")
)

type DB struct {
	Conn         *sql.DB
	Schema, Kind string
	Scope        protocol.QueueScope
	Timeout      time.Duration
}

type Tx struct {
	*sql.Tx
	Schema, Key  string
	Ref          protocol.QueueRef
	At           time.Time
	Version      string
	Allocation   task.Allocation
	Reservations []task.Reservation
	Progress     []task.ResidentProgress
}

func Key(v any) string { b, _ := json.Marshal(v); return string(b) }

func (t *Tx) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := t.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&now)
	return now.UTC(), err
}

func (t *Tx) Before(ctx context.Context, deadline time.Time) error {
	now, err := t.Now(ctx)
	if err != nil {
		return err
	}
	if !now.Before(deadline) {
		return ErrStale
	}
	return nil
}

// Bind 在同一个事务中读取实际库标识。更新控制行使同池并发写入串行化。
// 不同池独立，读操作使用只读一致快照，不创建控制行。
func (db DB) Bind(ctx context.Context, tx *sql.Tx, q protocol.QueueRef, write bool) (*Tx, error) {
	if q.Scope != db.Scope || q.Pool.Name == "" || q.Pool.Namespace == "" {
		return nil, ErrScope
	}
	var scope protocol.QueueScope
	if err := tx.QueryRowContext(ctx, "SELECT scope FROM "+db.Schema+".queue_identity").Scan(&scope); err != nil {
		return nil, err
	}
	if scope != q.Scope {
		return nil, ErrScope
	}
	t := &Tx{Tx: tx, Schema: db.Schema, Ref: q, Key: Key(q.Pool)}
	control := db.Schema + ".control"
	query := "SELECT kind,revision,allocation,reservations,progress FROM " + control + " WHERE pool=$1"
	if write {
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+control+"(pool,kind) VALUES($1,$2) ON CONFLICT DO NOTHING", t.Key, db.Kind); err != nil {
			return nil, err
		}
		query = "UPDATE " + control + " SET revision=revision+1 WHERE pool=$1 RETURNING kind,revision,allocation,reservations,progress"
	}
	var a, r, p []byte
	var kind string
	var version int64
	err := tx.QueryRowContext(ctx, query, t.Key).Scan(&kind, &version, &a, &r, &p)
	if err == nil {
		if kind != db.Kind {
			return nil, ErrScope
		}
		if err = json.Unmarshal(a, &t.Allocation); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(r, &t.Reservations); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(p, &t.Progress); err != nil {
			return nil, err
		}
	} else if write || !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if t.Allocation.Queue != (protocol.QueueRef{}) && t.Allocation.Queue != q {
		return nil, ErrScope
	}
	t.Allocation.Queue = q
	t.Version = strconv.FormatInt(version, 10)
	t.At, err = t.Now(ctx)
	return t, err
}

func Retryable(err error) bool {
	if errors.Is(err, ErrChanged) {
		return true
	}
	var state interface{ SQLState() string }
	return errors.As(err, &state) && (state.SQLState() == "40001" || state.SQLState() == "40P01")
}

func (db DB) Run(ctx context.Context, q protocol.QueueRef, write bool, fn func(context.Context, *Tx) error) (Status, error) {
	ctx, cancel := context.WithTimeout(ctx, db.Timeout)
	defer cancel()
	for tries := 0; ; tries++ {
		status, err := db.once(ctx, q, write, fn)
		if status != Conflict || tries >= 4 {
			return status, err
		}
		select {
		case <-ctx.Done():
			return RolledBack, ctx.Err()
		case <-time.After(time.Millisecond << tries):
		}
	}
}

func (db DB) once(ctx context.Context, q protocol.QueueRef, write bool, fn func(context.Context, *Tx) error) (Status, error) {
	level := sql.LevelRepeatableRead
	if write {
		level = sql.LevelSerializable
	}
	tx, err := db.Conn.BeginTx(ctx, &sql.TxOptions{Isolation: level, ReadOnly: !write})
	if err != nil {
		return RolledBack, err
	}
	defer tx.Rollback()
	t, err := db.Bind(ctx, tx, q, write)
	if err == nil {
		err = fn(ctx, t)
	}
	if err != nil {
		if Retryable(err) {
			return Conflict, err
		}
		return RolledBack, err
	}
	if err = tx.Commit(); err != nil {
		if Retryable(err) {
			return Conflict, err
		}
		return Uncertain, err
	}
	return Committed, nil
}

func (t *Tx) SaveControl(ctx context.Context, install bool) error {
	a, err := json.Marshal(t.Allocation)
	if err != nil {
		return err
	}
	r, err := json.Marshal(t.Reservations)
	if err != nil {
		return err
	}
	p, err := json.Marshal(t.Progress)
	if err != nil {
		return err
	}
	if !install {
		_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".control SET reservations=$2,progress=$3 WHERE pool=$1", t.Key, string(r), string(p))
		return err
	}
	_, err = t.ExecContext(ctx, "UPDATE "+t.Schema+".control SET allocation=$2,reservations=$3,progress=$4 WHERE pool=$1", t.Key, string(a), string(r), string(p))
	return err
}
