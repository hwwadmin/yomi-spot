package engine

import (
	"context"
	"errors"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/internal/snapshot"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

var (
	errClosed    = errors.New("engine stopped")
	errPool      = errors.New("invalid or inactive pool")
	errOwnership = errors.New("unverified pool or node ownership")
)

// New 创建一次 Run 的引擎。所有变更串行执行，调用返回后不再引用上一版依赖。
func New() Engine {
	return &runtime{calls: make(chan func()), done: make(chan struct{}), start: make(chan struct{}, 1)}
}

type runtime struct {
	calls       chan func()
	done, start chan struct{}
	config      Config
	store       state.Store
	pools       map[protocol.Pool]*pool
}

type pool struct {
	config                      PoolConfig
	deps                        PoolDependencies
	store                       state.Store
	lease                       state.Lease
	snapshot                    state.Snapshot
	members                     map[protocol.WorkerID]*member
	boots                       map[protocol.WorkerID]map[string]bool
	pending                     map[string]protocol.Capacity
	allocation                  task.Allocation
	proposedRevision            uint64 // 包括已尝试发布但尚未查明的版本。
	policy                      Timing
	versions                    protocol.Versions
	paused                      bool
	nextMaintenance, nextReview time.Time
	blockers                    []string
	estimate                    *Estimate
}

type member struct {
	session.Current
	principal         string
	instance          *protocol.InstanceID
	build             protocol.Build
	maximum, capacity protocol.Capacity
	intent            protocol.Intent
	draining          bool
	idleSince         time.Time
}

func (e *runtime) call(ctx context.Context, fn func() error) error {
	finished := make(chan error, 1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.done:
		return errClosed
	case e.calls <- func() {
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

func (e *runtime) withPool(ctx context.Context, id protocol.Pool, fn func(*pool) error) error {
	return e.call(ctx, func() error {
		p := e.pools[id]
		if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
			return errPool
		}
		return fn(p)
	})
}

func defaults(c *Config) error {
	t := &c.Timing
	if c.ControllerID == "" || c.MaintenanceBatch < 0 || t.ReconcileInterval < 0 || t.MaintenanceInterval < 0 || t.LeaseDuration < 0 || t.RenewInterval < 0 ||
		t.HeartbeatTimeout < 0 || t.PermitDuration < 0 || t.CommandTimeout < 0 || t.OperationTimeout < 0 || t.ShutdownTimeout < 0 {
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
	e.config, e.store = c, deps.Store
	e.pools = make(map[protocol.Pool]*pool)
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.Timing.ShutdownTimeout)
		defer cancel()
		for _, p := range e.pools {
			_ = p.store.Release(cleanup, p.lease)
		}
		e.pools = nil
		e.store = nil
	}()
	tick := time.NewTimer(0)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case fn := <-e.calls:
			fn()
		case <-tick.C:
			for _, p := range e.pools {
				call, cancel := context.WithTimeout(ctx, c.Timing.OperationTimeout)
				if err := p.cycle(call, c); err != nil {
					p.blockers = []string{err.Error()}
				}
				cancel()
			}
		}
		period := min(c.Timing.ReconcileInterval, c.Timing.MaintenanceInterval, c.Timing.RenewInterval)
		for _, p := range e.pools {
			period = min(period, time.Until(p.nextReview), time.Until(p.nextMaintenance))
		}
		// 高频心跳不能反复推迟已到期的调度周期。
		tick.Reset(max(0, period))
	}
	return ctx.Err()
}

func (p *pool) commit(ctx context.Context, change state.Change) error {
	change.Lease = p.lease
	change.ExpectedRevision = p.snapshot.Revision
	rev, err := p.store.Commit(ctx, change)
	if err != nil {
		return errOwnership
	}
	p.snapshot.Revision = rev
	snapshot.Apply(&p.snapshot, change)
	return nil
}

func (p *pool) cycle(ctx context.Context, c Config) error {
	now := time.Now()
	if !now.Add(p.policy.LeaseDuration - p.policy.RenewInterval).Before(p.lease.ExpiresAt) {
		renewed, err := p.store.Renew(ctx, p.lease, p.policy.LeaseDuration)
		if err != nil || renewed.Epoch != p.lease.Epoch || renewed.Holder != p.lease.Holder || renewed.Pool != p.lease.Pool || !renewed.ExpiresAt.After(now) {
			p.nextReview, p.nextMaintenance = now.Add(p.policy.ReconcileInterval), now.Add(p.policy.MaintenanceInterval)
			return errOwnership
		}
		p.lease = renewed
	}
	if !now.Before(p.nextMaintenance) {
		p.nextMaintenance = now.Add(c.Timing.MaintenanceInterval)
		if m := p.deps.Queue.Maintenance; m != nil {
			if _, err := m.Maintain(ctx, p.config.Routing.Queue, c.MaintenanceBatch); err != nil {
				return errors.New("maintenance_failed")
			}
		}
	}
	if now.Before(p.nextReview) {
		return nil
	}
	p.nextReview = now.Add(min(c.Timing.ReconcileInterval, p.config.Claims.ResidentCheckInterval))
	if err := p.reconcile(ctx); err != nil {
		// 云端事实不全时保留占位并冻结云操作，常驻仍可办理授权。
		paused := p.paused
		p.paused = true
		defer func() { p.paused = paused }()
		if e := p.schedule(ctx); e != nil {
			return e
		}
		return err
	}
	return p.schedule(ctx)
}
