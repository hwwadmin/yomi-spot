package pgqueue

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 只合并同一连接池、同一队列的撤销观察。快照不能参与领取或提交裁决。
type watchKey struct {
	db  txqueue.DB
	ref protocol.QueueRef
}
type watchBatch struct {
	mu       sync.Mutex
	members  map[protocol.Session]int
	recent   map[task.ExecutionID]struct{}
	snapshot map[protocol.Session]map[task.ExecutionID]task.Ownership
	next     time.Time
	wake     atomic.Bool
}

var watches = struct {
	sync.Mutex
	groups map[watchKey]*watchBatch
}{groups: make(map[watchKey]*watchBatch)}

func (k watchKey) notify(x task.ExecutionID) {
	watches.Lock()
	if b := watches.groups[k]; b != nil && b.members[x.Session] > 0 {
		// 若首次轮询前执行已被收回，也应通知原持有者。
		if b.recent == nil {
			b.recent = make(map[task.ExecutionID]struct{})
		}
		b.recent[x] = struct{}{}
		b.wake.Store(true)
	}
	watches.Unlock()
}

func (k watchKey) join(id protocol.Session) (*watchBatch, func()) {
	watches.Lock()
	b := watches.groups[k]
	if b == nil {
		b = &watchBatch{members: make(map[protocol.Session]int)}
		watches.groups[k] = b
	}
	b.members[id]++
	b.wake.Store(true)
	watches.Unlock()
	return b, func() {
		watches.Lock()
		defer watches.Unlock()
		b.members[id]--
		if b.members[id] == 0 {
			delete(b.members, id)
		}
		if len(b.members) == 0 {
			delete(watches.groups, k)
		}
	}
}

func (b *watchBatch) poll(ctx context.Context, k watchKey, id protocol.Session) (map[task.ExecutionID]task.Ownership, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !time.Now().Before(b.next) || b.wake.Load() && len(b.snapshot) == 0 {
		watches.Lock()
		b.wake.Store(false)
		recent := b.recent
		b.recent = nil
		ids := make([]string, 0, len(b.members))
		for s := range b.members {
			ids = append(ids, s.ID)
		}
		watches.Unlock()
		next := make(map[protocol.Session]map[task.ExecutionID]task.Ownership)
		_, err := k.db.Execution(ctx, k.ref, task.ExecutionID{}, txqueue.Observe, func(ctx context.Context, t *txqueue.Tx) error {
			rows, err := t.QueryContext(ctx, "SELECT a.data#>'{Execution,ID}',COALESCE((j.data->>'Cancel')::boolean,false) FROM "+t.Schema+".attempts a JOIN "+t.Schema+".jobs j USING(pool,task_id) WHERE a.pool=$1 AND a.active AND (a.data#>>'{Execution,ID,Session,ID}') IN (SELECT jsonb_array_elements_text($2::jsonb)) AND (a.data#>>'{Execution,ExpiresAt}')::timestamptz>$3", t.Key, txqueue.Key(ids), t.At)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var raw []byte
				var x task.ExecutionID
				var canceled bool
				if err := rows.Scan(&raw, &canceled); err != nil {
					return err
				}
				if err := json.Unmarshal(raw, &x); err != nil {
					return err
				}
				if next[x.Session] == nil {
					next[x.Session] = make(map[task.ExecutionID]task.Ownership)
				}
				next[x.Session][x] = task.Held
				if canceled {
					next[x.Session][x] = task.CancelRequested
				}
			}
			return rows.Err()
		})
		if err != nil {
			return nil, err
		}
		for x := range recent {
			if next[x.Session] == nil {
				next[x.Session] = make(map[task.ExecutionID]task.Ownership)
			}
			if next[x.Session][x] == "" {
				next[x.Session][x] = task.Revoked
			}
		}
		b.snapshot = next
		b.next = time.Now().Add(150 * time.Millisecond)
		if len(next) == 0 {
			b.next = time.Now().Add(2 * time.Second)
		}
	}
	out := make(map[task.ExecutionID]task.Ownership, len(b.snapshot[id]))
	for x, s := range b.snapshot[id] {
		out[x] = s
	}
	return out, nil
}
