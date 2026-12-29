package pgstate

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"github.com/hwwadmin/yomi-spot/internal/snapshot"
	"strconv"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/internal/pgutil"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

//go:embed migrations/*.sql
var migrations embed.FS

var ErrConflict = errors.New("state lease, revision or scope changed")

type store struct {
	Config
	schema string
}

func Migrate(ctx context.Context, c Config) error {
	s, err := pgutil.Schema(c.Schema, "spot_state")
	if err != nil {
		return err
	}
	return pgutil.Migrate(ctx, c.DB, s, "state", migrations)
}

// Open 只验证宿主已经安装的状态库，连接池由宿主关闭。
func Open(ctx context.Context, c Config) (state.Store, error) {
	s, err := pgutil.Schema(c.Schema, "spot_state")
	if err != nil || c.DB == nil || c.TransactionTimeout < 0 || c.LockTimeout < 0 || c.EventRetention < 0 {
		return nil, errors.New("invalid state binding")
	}
	if c.TransactionTimeout == 0 {
		c.TransactionTimeout = 5 * time.Second
	}
	if _, err = c.DB.ExecContext(ctx, "SELECT revision FROM "+s+".pools LIMIT 0"); err != nil {
		return nil, err
	}
	return &store{Config: c, schema: s}, nil
}

func (s *store) write(ctx context.Context, fn func(context.Context, *sql.Tx) error) error {
	ctx, cancel := context.WithTimeout(ctx, s.TransactionTimeout)
	defer cancel()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if s.LockTimeout > 0 {
		if _, err = tx.ExecContext(ctx, "SELECT set_config('lock_timeout',$1,true)", strconv.FormatInt(max(1, s.LockTimeout.Milliseconds()), 10)+"ms"); err != nil {
			return err
		}
	}
	if err = fn(ctx, tx); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrConflict
		}
		return err
	}
	return tx.Commit()
}

func (s *store) Acquire(ctx context.Context, p protocol.Pool, holder string, ttl time.Duration) (state.Lease, error) {
	l := state.Lease{Pool: p, Holder: holder}
	if p.Namespace == "" || p.Name == "" || holder == "" || ttl.Microseconds() <= 0 {
		return l, ErrConflict
	}
	err := s.write(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+s.schema+".pools(namespace,pool) VALUES($1,$2) ON CONFLICT DO NOTHING", p.Namespace, p.Name); err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, "UPDATE "+s.schema+`.pools SET holder=$3,epoch=epoch+1,expires_at=clock_timestamp()+$4*interval '1 microsecond'
   WHERE namespace=$1 AND pool=$2 AND expires_at<=clock_timestamp() RETURNING epoch,expires_at`, p.Namespace, p.Name, holder, ttl.Microseconds()).Scan(&l.Epoch, &l.ExpiresAt)
	})
	return l, err
}

func (s *store) Renew(ctx context.Context, l state.Lease, ttl time.Duration) (state.Lease, error) {
	if ttl.Microseconds() <= 0 {
		return l, ErrConflict
	}
	err := s.write(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "UPDATE "+s.schema+`.pools SET expires_at=clock_timestamp()+$5*interval '1 microsecond'
   WHERE namespace=$1 AND pool=$2 AND holder=$3 AND epoch=$4 AND expires_at>clock_timestamp() RETURNING expires_at`,
			l.Pool.Namespace, l.Pool.Name, l.Holder, l.Epoch, ttl.Microseconds()).Scan(&l.ExpiresAt)
	})
	return l, err
}
func (s *store) Release(ctx context.Context, l state.Lease) error {
	return s.write(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var epoch uint64
		return tx.QueryRowContext(ctx, "UPDATE "+s.schema+`.pools SET holder='',expires_at=clock_timestamp()
   WHERE namespace=$1 AND pool=$2 AND holder=$3 AND epoch=$4 AND expires_at>clock_timestamp() RETURNING epoch`,
			l.Pool.Namespace, l.Pool.Name, l.Holder, l.Epoch).Scan(&epoch)
	})
}

func (s *store) Read(ctx context.Context, p protocol.Pool) (state.Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, s.TransactionTimeout)
	defer cancel()
	var snap state.Snapshot
	var data []byte
	var rev uint64
	err := s.DB.QueryRowContext(ctx, "SELECT revision,snapshot FROM "+s.schema+".pools WHERE namespace=$1 AND pool=$2", p.Namespace, p.Name).Scan(&rev, &data)
	if errors.Is(err, sql.ErrNoRows) {
		return state.Snapshot{Pool: p}, nil
	}
	if err != nil {
		return snap, err
	}
	if err = json.Unmarshal(data, &snap); err != nil {
		return snap, err
	}
	snap.Pool, snap.Revision = p, rev
	return snap, nil
}

func (s *store) Commit(ctx context.Context, c state.Change) (uint64, error) {
	l := c.Lease
	p := l.Pool
	var revision uint64
	err := s.write(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var raw []byte
		guard := " WHERE namespace=$1 AND pool=$2 AND holder=$3 AND epoch=$4 AND revision=$5 AND expires_at>clock_timestamp()"
		if err := tx.QueryRowContext(ctx, "SELECT snapshot FROM "+s.schema+".pools"+guard+" FOR UPDATE", p.Namespace, p.Name, l.Holder, l.Epoch, c.ExpectedRevision).Scan(&raw); err != nil {
			return err
		}
		var snap state.Snapshot
		if err := json.Unmarshal(raw, &snap); err != nil {
			return err
		}
		snap.Pool = p
		if q := c.QueueChange; q != nil {
			if q.From != snap.QueueScope || q.To == "" || q.OperationID == "" || q.From == q.To {
				return ErrConflict
			}
			snap.QueueScope = q.To
		}
		for _, n := range c.Nodes {
			if n.Owner.Pool != p || n.Owner.NodeID == "" {
				return ErrConflict
			}
		}
		for _, v := range c.Sessions {
			if v.ID.Worker.Pool != p || v.ID.Scope != snap.QueueScope {
				return ErrConflict
			}
		}
		for _, v := range c.Notifications {
			if v.Session.Worker.Pool != p || v.Session.Scope != snap.QueueScope || v.ID == "" {
				return ErrConflict
			}
		}
		snapshot.Apply(&snap, c)
		for _, event := range c.Events {
			data, err := json.Marshal(event)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO "+s.schema+".events VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING", p.Namespace, p.Name, event.ID, event.At, string(data)); err != nil {
				return err
			}
		}
		if s.EventRetention > 0 {
			if _, err := tx.ExecContext(ctx, "DELETE FROM "+s.schema+".events WHERE namespace=$1 AND pool=$2 AND observed_at < clock_timestamp()-$3*interval '1 microsecond'", p.Namespace, p.Name, s.EventRetention.Microseconds()); err != nil {
				return err
			}
		}
		data, err := json.Marshal(snap)
		if err != nil {
			return err
		}
		return tx.QueryRowContext(ctx, "UPDATE "+s.schema+".pools SET revision=revision+1,snapshot=$6"+guard+" RETURNING revision", p.Namespace, p.Name, l.Holder, l.Epoch, c.ExpectedRevision, string(data)).Scan(&revision)
	})
	return revision, err
}
