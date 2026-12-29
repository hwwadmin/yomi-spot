package engine

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// 仅合并普通上线和离线带来的复核，不能推迟已到期的撤权或租约检查。
func (p *pool) reviewSoon() {
	at := time.Now().Add(min(75*time.Millisecond, p.policy.ReconcileInterval/4))
	if p.nextReview.After(at) {
		p.nextReview = at
	}
}

// 耗时 I/O 不访问成员表。池循环等待期间只接受不改变容量、阶段、命令回执
// 的常规心跳。占用仅是报告，真正执行权由队列事务确认。抢占、重新注册和状态变化仍经完整的串行处理。
func (p *pool) waitIO(fn func() error) error {
	if p.beats == nil {
		return fn()
	}
	done := make(chan error, 1)
	go func() { done <- fn() }()
	for {
		select {
		case err := <-done:
			return err
		case hb := <-p.beats:
			hb(true)
		}
	}
}
func (e *runtime) heartbeat(ctx context.Context, h protocol.Heartbeat, fn func(*pool) error) error {
	id := h.Session.Worker.Pool
	l, err := e.findLoop(ctx, id, false)
	if err != nil {
		return err
	}
	result := make(chan error, 1)
	deferToLoop := false
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.done:
		return errClosed
	case l.beats <- func(busy bool) {
		p := l.current
		if ctx.Err() != nil {
			result <- ctx.Err()
			return
		}
		if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
			result <- errPool
			return
		}
		if busy {
			m := p.members[h.Session.Worker]
			if m == nil || !m.alive(time.Now(), p.policy.HeartbeatTimeout) || m.Latest == nil || m.Latest.Phase != h.Phase || m.Latest.Applied != h.Applied || h.Interruption != nil || m.Latest.Interruption != nil ||
				!reflect.DeepEqual(m.Latest.Offer, h.Offer) ||
				m.instance != nil && h.Phase == protocol.Ready && p.deploying(m.ID.Worker.ID) {
				deferToLoop = true
				result <- nil
				return
			}
		}
		result <- fn(p)
	}:
		err = <-result
	}
	if deferToLoop {
		return e.withPool(ctx, id, fn)
	}
	return err
}
func (p *pool) deploying(id string) bool {
	for _, n := range p.snapshot.Nodes {
		if n.Owner.NodeID == id && n.Phase == state.Deploying {
			return true
		}
	}
	return false
}

type sessionCall struct {
	ctx    context.Context
	apply  func(*pool) error
	result chan error
}

func (e *runtime) withSession(ctx context.Context, id protocol.Pool, source protocol.Source, fn func(*pool) error) error {
	if source != protocol.Resident {
		return e.withPool(ctx, id, fn)
	}
	l, err := e.findLoop(ctx, id, false)
	if err != nil {
		return err
	}
	c := sessionCall{ctx, fn, make(chan error, 1)}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.done:
		return errClosed
	case l.sessions <- c:
		return <-c.result
	}
}
func (p *pool) recordSession(ctx context.Context, s state.Session) error {
	if p.staged == nil {
		return p.commit(ctx, state.Change{Sessions: []state.Session{s}})
	}
	*p.staged = append(*p.staged, s)
	p.snapshot.Apply(state.Change{Sessions: []state.Session{s}})
	return nil
}

// 同批常驻注册和注销在私有副本上顺序核验。快照提交成功后才发布会话并应答。
func (l *poolLoop) sessionsBatch(ctx context.Context, c Config, first sessionCall) {
	batch := []sessionCall{first}
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
collect:
	for len(batch) < 64 {
		select {
		case next := <-l.sessions:
			batch = append(batch, next)
		case <-timer.C:
			break collect
		}
	}
	p := l.current
	if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
		for _, r := range batch {
			r.result <- errPool
		}
		return
	}
	shadow := *p
	shadow.members = maps.Clone(p.members)
	shadow.boots = maps.Clone(p.boots)
	for id, h := range shadow.boots {
		shadow.boots[id] = maps.Clone(h)
	}
	shadow.snapshot.Sessions = slices.Clone(p.snapshot.Sessions)
	var changes []state.Session
	shadow.staged = &changes
	pending := batch[:0]
	for _, r := range batch {
		if err := r.ctx.Err(); err != nil {
			r.result <- err
			continue
		}
		if err := r.apply(&shadow); err != nil {
			r.result <- err
			continue
		}
		pending = append(pending, r)
	}
	var err error
	if len(changes) > 0 {
		call, cancel := context.WithTimeout(ctx, c.Timing.OperationTimeout)
		defer cancel()
		err = p.commit(call, state.Change{Sessions: changes})
		if err == nil {
			p.members, p.boots, p.nextReview = shadow.members, shadow.boots, shadow.nextReview
		}
	}
	for _, r := range pending {
		r.result <- err
	}
}
