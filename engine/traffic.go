package engine

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

// 仅合并普通上线和离线带来的复核，不能推迟已到期的撤权或租约检查。
func (p *pool) reviewSoon() {
	delay := 75 * time.Millisecond
	if len(p.members) >= 64 {
		delay = 500 * time.Millisecond
	}
	at := time.Now().Add(min(delay, p.policy.ReconcileInterval/4))
	if p.nextReview.After(at) {
		p.nextReview = at
	}
}

// 耗时 I/O 不访问成员表。池循环等待期间可处理常规心跳和已下发运行许可的确认。
// 抢占、停领、排空和能力变化仍经完整的串行处理。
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
	deferToLoop, ready := false, false
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-l.done:
		return errClosed
	case l.beats <- func(busy bool) {
		p := l.current
		if p != nil && p.fenced {
			result <- protocol.ErrUnavailable
			return
		}
		if ctx.Err() != nil {
			result <- ctx.Err()
			return
		}
		if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
			result <- errPool
			return
		}
		if h.Phase == protocol.Ready && h.Interruption == nil && h.Session.Worker.Source == protocol.Spot && p.deploying(h.Session.Worker.ID) {
			ready = true
			result <- nil
			return
		}
		if busy {
			m := p.members[h.Session.Worker]
			// 接管后尚未注册的会话只核对持久身份，返回重注册或拒绝。
			// 不下发许可，也不在等待采样时修改成员表。
			if m == nil {
				result <- fn(p)
				return
			}
			if !m.alive(time.Now(), p.policy.HeartbeatTimeout) || m.Latest.Phase != h.Phase || !m.stableAck(h) || h.Interruption != nil || m.Latest.Interruption != nil ||
				!reflect.DeepEqual(m.Latest.Offer, h.Offer) {
				deferToLoop = true
				result <- nil
				return
			}
		}
		result <- fn(p)
	}:
		err = <-result
	}
	if ready {
		return e.withSession(ctx, id, nil, func(p *pool) error {
			if original := p.members[h.Session.Worker]; original != nil {
				cloned := *original
				p.members[h.Session.Worker] = &cloned
			}
			return fn(p)
		})
	}
	if deferToLoop {
		return e.withPool(ctx, id, fn)
	}
	return err
}

// 确认当前运行许可不改变参与采样的成员或收尾集合。两种来源都可在
// 采样期间确认，首次就绪仍由部署检查分流，身份和序号仍由正常心跳核对。
func (m *member) stableAck(h protocol.Heartbeat) bool {
	if m.Latest.Applied == h.Applied {
		return true
	}
	return h.Phase == protocol.Ready &&
		m.Issued.Intent == protocol.Run && m.Issued.Permit != nil &&
		h.Applied.Version == m.Issued.Version && !h.Applied.ClaimsStopped && !h.Applied.Drained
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
	instance *protocol.InstanceID
	ctx      context.Context
	apply    func(*pool) error
	result   chan error
}

func (e *runtime) withSession(ctx context.Context, id protocol.Pool, instance *protocol.InstanceID, fn func(*pool) error) error {
	l, err := e.findLoop(ctx, id, false)
	if err != nil {
		return err
	}
	c := sessionCall{instance: instance, ctx: ctx, apply: fn, result: make(chan error, 1)}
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
	p.staged.Sessions = append(p.staged.Sessions, s)
	p.snapshot.Apply(state.Change{Sessions: []state.Session{s}})
	return nil
}

// 同批注册只查询已绑定的实例，每个账号地域独立核验。不完整、重复或缺失的观测
// 不产生许可。观测仅在本批私有副本中有效，下一次注册必须重新询问云端。
func (p *pool) registrationBatch(ctx context.Context, batch []sessionCall) map[protocol.InstanceID]provider.Inventory {
	var facts map[protocol.InstanceID]provider.Inventory
	for _, c := range batch {
		if c.instance != nil && c.ctx.Err() == nil {
			if facts == nil {
				facts = make(map[protocol.InstanceID]provider.Inventory)
			}
			facts[*c.instance] = provider.Inventory{}
		}
	}
	if len(facts) == 0 {
		return nil
	}
	groups := map[provider.Scope][]protocol.InstanceID{}
	for _, n := range p.snapshot.Nodes {
		if n.Instance == nil || n.Phase == state.Ended || n.Phase == state.Terminating {
			continue
		}
		if _, ok := facts[*n.Instance]; ok {
			groups[n.Scope] = append(groups[n.Scope], *n.Instance)
		}
	}
	for scope, ids := range groups {
		cloud := p.provider(scope)
		if cloud == nil {
			continue
		}
		var inv provider.Inventory
		err := p.waitIO(func() error { var err error; inv, err = cloud.Observe(ctx, ids); return err })
		if err != nil || !inv.Complete {
			continue
		}
		for _, obs := range inv.Instances {
			if !slices.Contains(ids, obs.Instance) {
				continue
			}
			one := facts[obs.Instance]
			one.Complete, one.ObservedAt = true, inv.ObservedAt
			one.Instances = append(one.Instances, obs)
			facts[obs.Instance] = one
		}
	}
	return facts
}

// 同批注册、首次就绪和注销在私有副本上顺序核验。快照提交成功后才发布会话并应答。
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
	if p == nil || p.fenced || !time.Now().Before(p.lease.ExpiresAt) {
		err := errPool
		if p != nil && p.fenced {
			err = protocol.ErrUnavailable
		}
		for _, r := range batch {
			r.result <- err
		}
		return
	}
	call, cancel := context.WithTimeout(ctx, c.Timing.OperationTimeout)
	facts := p.registrationBatch(call, batch)
	cancel()
	if !time.Now().Before(p.lease.ExpiresAt) {
		for _, r := range batch {
			r.result <- errOwnership
		}
		return
	}
	shadow := *p
	shadow.registrationFacts = facts
	shadow.beats = nil
	shadow.members = maps.Clone(p.members)
	shadow.snapshot.Sessions = slices.Clone(p.snapshot.Sessions)
	shadow.snapshot.Nodes = slices.Clone(p.snapshot.Nodes)
	var changes state.Change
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
	if len(changes.Sessions)+len(changes.Nodes) > 0 {
		write, stop := context.WithTimeout(ctx, c.Timing.OperationTimeout)
		err = p.commit(write, changes)
		stop()
	}
	if err == nil {
		p.members, p.nextReview = shadow.members, shadow.nextReview
	}
	for _, r := range pending {
		r.result <- err
	}
}
