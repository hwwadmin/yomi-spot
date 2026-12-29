package engine

import (
	"context"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	errClosed    = errors.New("engine stopped")
	errPool      = errors.New("invalid or inactive pool")
	errOwnership = errors.New("unverified pool or node ownership")
)

// New 创建一次 Run 的引擎。同一池的变更串行执行，不同池分别调度，调用返回后不再引用上一版依赖。
func New() Engine {
	return &runtime{calls: make(chan func()), done: make(chan struct{}), start: make(chan struct{}, 1)}
}

type runtime struct {
	events      chan<- Event
	calls       chan func()
	done, start chan struct{}
	config      Config
	store       state.Store
	pools       map[protocol.Pool]*poolLoop
	runCtx      context.Context
}

type poolLoop struct {
	beats    chan func(bool)
	sessions chan sessionCall
	current  *pool
	calls    chan func()
	done     chan struct{}
}

type pool struct {
	beats                                  chan func(bool)
	staged                                 *[]state.Session
	events                                 chan<- Event
	config                                 PoolConfig
	deps                                   PoolDependencies
	store                                  state.Store
	lease                                  state.Lease
	snapshot                               state.Snapshot
	members                                map[protocol.WorkerID]*member
	boots                                  map[protocol.WorkerID]map[string]bool
	pending                                map[string]protocol.Capacity
	allocation                             task.Allocation
	proposedRevision                       uint64 // 包括已尝试发布但尚未查明的版本。
	policy                                 Timing
	versions                               protocol.Versions
	freezeCloud                            bool
	nextMaintenance, nextReview, nextRenew time.Time
	offline                                map[string]time.Time
	blockers                               []string
	estimate                               *Estimate
}

type member struct {
	session.Current
	principal                                          string
	instance                                           *protocol.InstanceID
	build                                              protocol.Build
	maximum, capacity                                  protocol.Capacity
	intent                                             protocol.Intent
	draining                                           bool
	idleSince                                          time.Time
	recheckAt, unackedSince, drainSince, checkingSince time.Time
	timeoutReason                                      string
	metrics                                            []protocol.Metric
	metricsAt                                          time.Time
	resumeUntil                                        time.Time
}

func dispatch(ctx context.Context, done <-chan struct{}, calls chan<- func(), fn func() error) error {
	finished := make(chan error, 1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return errClosed
	case calls <- func() {
		if ctx.Err() != nil {
			finished <- ctx.Err()
		} else {
			finished <- fn()
		}
	}:
		// 已传入的调用须实际结束后才能把依赖归还宿主。
		return <-finished
	}
}

// 注册表只负责分发，不在持有注册表时访问云端、数据库或调用宿主。
func (e *runtime) findLoop(ctx context.Context, id protocol.Pool, create bool) (*poolLoop, error) {
	var l *poolLoop
	err := dispatch(ctx, e.done, e.calls, func() error {
		l = e.pools[id]
		if l != nil {
			select {
			case <-l.done:
				delete(e.pools, id)
				l = nil
			default:
			}
		}
		if l == nil {
			if !create {
				return errPool
			}
			l = &poolLoop{beats: make(chan func(bool)), sessions: make(chan sessionCall), calls: make(chan func()), done: make(chan struct{})}
			e.pools[id] = l
			go func(l *poolLoop) {
				l.run(e.runCtx, e.config)
				// 失败的首次装配和已移除的池不长期占用注册表。
				select {
				case <-e.done:
				case e.calls <- func() {
					if e.pools[id] == l {
						delete(e.pools, id)
					}
				}:
				}
			}(l)
		}
		return nil
	})
	return l, err
}
func (e *runtime) onPool(ctx context.Context, id protocol.Pool, create bool, fn func(*poolLoop) error) error {
	l, err := e.findLoop(ctx, id, create)
	if err != nil {
		return err
	}
	return dispatch(ctx, l.done, l.calls, func() error { return fn(l) })
}

func (e *runtime) withPool(ctx context.Context, id protocol.Pool, fn func(*pool) error) error {
	return e.onPool(ctx, id, false, func(l *poolLoop) error {
		p := l.current
		if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
			return errPool
		}
		return fn(p)
	})
}

func defaults(c *Config) error {
	t := &c.Timing
	if c.ControllerID == "" || c.MaintenanceBatch < 0 || t.ReconcileInterval < 0 || t.MaintenanceInterval < 0 || t.LeaseDuration < 0 || t.RenewInterval < 0 ||
		t.OfflineGrace < 0 || t.HeartbeatTimeout < 0 || t.PermitDuration < 0 || t.CommandTimeout < 0 || t.OperationTimeout < 0 || t.ShutdownTimeout < 0 {
		return errPool
	}
	if c.Versions == (protocol.Versions{}) {
		c.Versions = protocol.Versions{Min: 1, Max: 1}
	}
	if _, ok := c.Versions.Negotiate(c.Versions); !ok {
		return errPool
	}
	if t.ReconcileInterval == 0 {
		t.ReconcileInterval = DefaultReconcileInterval
	}
	if t.MaintenanceInterval == 0 {
		t.MaintenanceInterval = t.ReconcileInterval
	}
	if t.LeaseDuration == 0 {
		t.LeaseDuration = DefaultLeaseDuration
	}
	if t.RenewInterval == 0 {
		t.RenewInterval = DefaultRenewInterval
	}
	if t.HeartbeatTimeout == 0 {
		t.HeartbeatTimeout = DefaultHeartbeatTimeout
	}
	if t.PermitDuration == 0 {
		t.PermitDuration = DefaultPermitDuration
	}
	if t.OfflineGrace == 0 {
		t.OfflineGrace = max(t.HeartbeatTimeout, t.PermitDuration)
	}
	if t.OfflineGrace < t.PermitDuration {
		return errPool
	}
	if t.CommandTimeout == 0 {
		t.CommandTimeout = t.HeartbeatTimeout
	}
	if t.OperationTimeout == 0 {
		t.OperationTimeout = 5 * time.Second
	}
	if t.ShutdownTimeout == 0 {
		t.ShutdownTimeout = 5 * time.Second
	}
	if c.MaintenanceBatch == 0 {
		c.MaintenanceBatch = 100
	}
	if t.RenewInterval >= t.LeaseDuration || t.PermitDuration >= t.LeaseDuration || t.ReconcileInterval >= t.PermitDuration {
		return errPool
	}
	return nil
}

func (e *runtime) Run(ctx context.Context, c Config, deps Dependencies) error {
	select {
	case e.start <- struct{}{}:
	default:
		return errClosed
	}
	defer close(e.done)
	if deps.Store == nil || defaults(&c) != nil {
		return errPool
	}
	e.config, e.store, e.events = c, deps.Store, deps.Events
	e.pools = make(map[protocol.Pool]*poolLoop)
	e.runCtx = ctx
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case fn := <-e.calls:
			fn()
		}
	}
	for _, l := range e.pools {
		<-l.done
	}
	e.pools = nil
	e.store = nil
	return ctx.Err()
}

func (l *poolLoop) run(ctx context.Context, c Config) {
	defer close(l.done)
	tick := time.NewTimer(c.Timing.LeaseDuration)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case hb := <-l.beats:
			hb(false)
		case sc := <-l.sessions:
			l.sessionsBatch(ctx, c, sc)
		case fn := <-l.calls:
			fn()
		case <-tick.C:
			if p := l.current; p != nil {
				call, cancel := context.WithTimeout(ctx, c.Timing.OperationTimeout)
				if err := p.cycle(call, c); err != nil {
					p.blockers = []string{err.Error()}
					p.emit(Event{Code: "cycle_failed", ReasonCode: err.Error()})
				}
				cancel()
			}
		}
		p := l.current
		if p == nil {
			return
		}
		p.beats = l.beats
		period := min(time.Until(p.nextReview), time.Until(p.nextMaintenance), time.Until(p.nextRenew))
		tick.Reset(max(0, period))
	}
	if p := l.current; p != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.Timing.ShutdownTimeout)
		defer cancel()
		_ = p.store.Release(cleanup, p.lease)
	}
}

func (p *pool) commit(ctx context.Context, change state.Change) error {
	change.Lease = p.lease
	change.ExpectedRevision = p.snapshot.Revision
	rev, err := p.store.Commit(ctx, change)
	if err != nil {
		return errOwnership
	}
	p.snapshot.Revision = rev
	p.snapshot.Apply(change)
	return nil
}

func (p *pool) cycle(ctx context.Context, c Config) error {
	now := time.Now()
	if !now.Before(p.lease.ExpiresAt) {
		p.nextReview, p.nextMaintenance, p.nextRenew = now.Add(p.policy.ReconcileInterval), now.Add(p.policy.MaintenanceInterval), now.Add(p.policy.RenewInterval)
		fresh, err := acquirePool(ctx, p.store, c, p.config, p.deps, p.events)
		if err != nil {
			return err
		}
		if fresh.lease.Epoch <= p.lease.Epoch {
			_ = fresh.store.Release(ctx, fresh.lease)
			return errOwnership
		}
		fresh.restoreCapacity()
		fresh.beats = p.beats
		*p = *fresh
		p.emit(Event{Code: "lease_reacquired"})
		now = time.Now()
	}
	if !now.Add(p.policy.LeaseDuration - p.policy.RenewInterval).Before(p.lease.ExpiresAt) {
		renewed, err := p.store.Renew(ctx, p.lease, p.policy.LeaseDuration)
		if err != nil || renewed.Epoch != p.lease.Epoch || renewed.Holder != p.lease.Holder || renewed.Pool != p.lease.Pool || !renewed.ExpiresAt.After(time.Now()) {
			p.nextReview, p.nextMaintenance = now.Add(p.policy.ReconcileInterval), now.Add(p.policy.MaintenanceInterval)
			p.nextRenew = now.Add(min(p.policy.ReconcileInterval, p.policy.RenewInterval))
			p.emit(Event{Code: "lease_renew_failed"})
			return errOwnership
		}
		p.lease = renewed
	}
	p.nextRenew = p.lease.ExpiresAt.Add(p.policy.RenewInterval - p.policy.LeaseDuration)
	if !now.Before(p.nextMaintenance) {
		p.nextMaintenance = now.Add(c.Timing.MaintenanceInterval)
		if keep := p.config.EndedNodeRetention; keep > 0 {
			cut := now.Add(-max(time.Hour, keep))
			if old := p.snapshot.PrunableNodes(cut); len(old) > 0 {
				if err := p.commit(ctx, state.Change{PruneEndedBefore: cut}); err != nil {
					return err
				}
				for id := range old {
					w := protocol.WorkerID{Pool: p.lease.Pool, Source: protocol.Spot, ID: id}
					delete(p.boots, w)
					delete(p.members, w)
				}
			}
		}
		if m := p.deps.Queue.Maintenance; m != nil {
			if err := p.waitIO(func() error { _, err := m.Maintain(ctx, p.config.Routing.Queue, c.MaintenanceBatch); return err }); err != nil {
				p.nextReview = p.nextMaintenance
				return errors.New("maintenance_failed")
			}
		}
	}
	if now.Before(p.nextReview) {
		return nil
	}
	p.nextReview = now.Add(min(c.Timing.ReconcileInterval, p.config.Claims.ResidentCheckInterval))
	p.reviewCommands(now)
	if err := p.reconcile(ctx); err != nil {
		// 云端事实不全时保留占位并冻结云操作，常驻仍可办理授权。
		p.freezeCloud = true
		defer func() { p.freezeCloud = false }()
		if e := p.schedule(ctx); e != nil {
			return e
		}
		return err
	}
	return p.schedule(ctx)
}
