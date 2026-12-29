package engine

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/internal/matching"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

func normalizeRetry(r *RetryPolicy) error {
	if len(r.Delays) > 0 {
		if r.InitialBackoff != 0 || r.MaxBackoff != 0 || r.MaxAttempts != 0 && r.MaxAttempts < len(r.Delays)+1 || slices.ContainsFunc(r.Delays, func(d time.Duration) bool { return d <= 0 }) {
			return errPool
		}
		r.MaxAttempts = max(r.MaxAttempts, len(r.Delays)+1)
		r.Delays = slices.Clone(r.Delays)
		return nil
	}
	if r.MaxAttempts < 0 || r.InitialBackoff < 0 || r.MaxBackoff < 0 {
		return errPool
	}

	if r.MaxAttempts == 0 {
		r.MaxAttempts = DefaultMaxAttempts
	}
	if r.InitialBackoff == 0 {
		r.InitialBackoff = DefaultInitialBackoff
	}
	if r.MaxBackoff == 0 {
		r.MaxBackoff = DefaultMaxBackoff
	}
	if r.InitialBackoff > r.MaxBackoff {
		return errPool
	}

	return nil
}

// ValidatePool 执行与 ApplyPool 一致的本地预检，不获取租约、不访问云端、不启用调度。
func ValidatePool(config Config, c PoolConfig, d PoolDependencies) error {
	if err := defaults(&config); err != nil {
		return err
	}
	return configure(&c, &d, config)
}

func configure(c *PoolConfig, d *PoolDependencies, config Config) error {
	t := config.Timing
	q := c.Routing.Queue
	if c.EndedNodeRetention < 0 || q.Scope == "" || q.Pool.Name == "" || q.Pool.Namespace == "" || len(c.Routing.Routes) == 0 {
		return errPool
	}
	c.Routing.Routes = slices.Clone(c.Routing.Routes)
	seen := map[protocol.TaskType]bool{}
	for _, r := range c.Routing.Routes {
		if !matching.ValidRoute(r) || seen[r.Type] {
			return errPool
		}
		seen[r.Type] = true
	}
	a := d.Queue
	for _, capability := range []task.Scoped{a.Demand, a.Admission, a.Occupancy, a.Recovery, a.Maintenance, a.Compatibility} {
		if capability != nil && capability.Scope() != q.Scope {
			return errOwnership
		}
	}
	c.Residents = slices.Clone(c.Residents)
	for i, r := range c.Residents {
		if r.ID == "" || r.Principal == "" || r.Capacity.Slots <= 0 || slices.ContainsFunc(c.Residents[:i], func(prev Resident) bool { return prev.ID == r.ID }) {
			return errPool
		}
		if len(r.Capacity.Routes) == 0 {
			r.Capacity.Routes = c.Routing.Routes
		}
		if !validWorkload(r.Capacity, c.Routing.Routes) {
			return errPool
		}
		c.Residents[i].Capacity = r.Capacity.Clone()
	}
	mixed := len(c.Residents) > 0 && c.Spot != nil
	if c.Claims.Mode == "" {
		c.Claims.Mode = protocol.SingleSource
		if mixed {
			c.Claims.Mode = protocol.AtomicReservation
		}
	}
	switch c.Claims.Mode {
	case protocol.AtomicReservation:
		if a.Admission == nil {
			return errPool
		}
	case protocol.SingleSource:
		if mixed {
			return errPool
		}
	case protocol.BoundedPrefetch:
		if c.Claims.MaxPrefetch <= 0 {
			return errPool
		}
	default:
		return errPool
	}
	if c.Claims.ResidentCheckInterval == 0 {
		c.Claims.ResidentCheckInterval = t.ReconcileInterval
	}
	if c.Claims.ResidentCheckInterval <= 0 || c.Claims.ResidentCheckInterval >= t.PermitDuration || c.Claims.ResidentResponseTimeout < 0 || c.Claims.MaxPrefetch < 0 {
		return errPool
	}
	if c.Claims.Mode == protocol.AtomicReservation && c.Claims.ResidentResponseTimeout == 0 {
		c.Claims.ResidentResponseTimeout = 2 * t.ReconcileInterval
	}
	if a.UsesRetryPlan && a.Admission == nil || !a.UsesRetryPlan && !reflect.DeepEqual(c.Retry, RetryPolicy{}) {
		return errPool
	}
	if !a.UsesRetryPlan && len(c.RetryByCode) > 0 {
		return errPool
	}
	if a.UsesRetryPlan {
		if err := normalizeRetry(&c.Retry); err != nil {
			return err
		}
		c.RetryByCode = maps.Clone(c.RetryByCode)
		for code, r := range c.RetryByCode {
			if code == "" || normalizeRetry(&r) != nil {
				return errPool
			}
			c.RetryByCode[code] = r
		}
	}
	if c.Spot != nil {
		spot := *c.Spot
		// 已声明部署目标时先校验制品。没有制品的本地模拟池仍可直接注入进程。
		if !reflect.DeepEqual(spot.Deployment, deploy.Deployment{}) {
			if err := spot.Deployment.Validate(config.Versions, nil); err != nil {
				return err
			}
			if spot.Deployment.ReadyTimeout == 0 {
				spot.Deployment.ReadyTimeout = 10 * time.Minute
			}
			if spot.Deployment.MaxConsecutiveFailures == 0 {
				spot.Deployment.MaxConsecutiveFailures = 3
			}
		}
		if err := spot.Scaling.Validate(); err != nil {
			return err
		}
		if spot.FixedDemandSlots != nil {
			n := *spot.FixedDemandSlots
			if n < 0 {
				return errPool
			}
			spot.FixedDemandSlots = &n
		} else if a.Demand == nil {
			return errPool
		}
		spot.Deployment.Artifact.Types = slices.Clone(spot.Deployment.Artifact.Types)
		spot.Deployment.Artifact.Features = slices.Clone(spot.Deployment.Artifact.Features)
		spot.Deployment.RequiredFeatures = slices.Clone(spot.Deployment.RequiredFeatures)
		c.Spot = &spot
		choices, err := scalingCandidates(*c, d.Providers, time.Now())
		if err != nil {
			return err
		}
		if len(choices) == 0 {
			return scalingError("Providers.Candidates")
		}
	}
	d.Providers = slices.Clone(d.Providers)
	for i, b := range d.Providers {
		if b.Provider == nil || b.Provider.Validate(b.Profile) != nil {
			return errPool
		}
		if check, ok := b.Provider.(provider.LaunchValidator); ok && c.Spot != nil {
			if err := check.ValidateLaunch(q.Pool, c.Spot.Deployment.Artifact.Build.DeploymentID); err != nil {
				return errPool
			}
		}
		b.Profile.Candidates = slices.Clone(b.Profile.Candidates)
		b.Workloads = maps.Clone(b.Workloads)
		for k, w := range b.Workloads {
			w.Routes = slices.Clone(w.Routes)
			w.TypeLimits = slices.Clone(w.TypeLimits)
			b.Workloads[k] = w
		}
		d.Providers[i] = b
	}
	return nil
}

func (e *runtime) ApplyPool(ctx context.Context, c PoolConfig, d PoolDependencies) (Retirement, error) {
	var result Retirement
	err := e.onPool(ctx, c.Routing.Queue.Pool, true, func(l *poolLoop) error {
		if err := configure(&c, &d, e.config); err != nil {
			return err
		}
		q := c.Routing.Queue
		p := l.current
		if p == nil {
			var err error
			p, err = acquirePool(ctx, e.store, e.config, c, d, e.events)
			if err != nil {
				return err
			}
			if c.StartPaused || p.snapshot.Pause.Claims {
				next := p.snapshot.Pause
				if c.StartPaused {
					next = state.Pause{Scaling: true, Claims: true}
				}
				if err = p.setPause(ctx, next); err != nil {
					cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.config.Timing.ShutdownTimeout)
					defer cancel()
					_ = p.store.Release(cleanup, p.lease)
					return err
				}
			}
		} else {
			if q != p.config.Routing.Queue || !time.Now().Before(p.lease.ExpiresAt) {
				return errOwnership
			}
			// 活跃会话需保持登记身份和实际队列范围，换模式先停旧进程。
			for id, m := range p.members {
				if m.Mode != c.Claims.Mode {
					return errPool
				}
				if id.Source == protocol.Resident {
					if !slices.ContainsFunc(c.Residents, func(r Resident) bool { return r.ID == id.ID && r.Principal == m.principal }) {
						return errPool
					}
				}
			}
			for _, n := range p.snapshot.Nodes {
				if n.Phase != state.Ended && (c.Spot == nil || !slices.ContainsFunc(d.Providers, func(b ProviderBinding) bool { return b.Profile.Scope == n.Scope })) {
					return errOwnership
				}
			}
			if err := p.checkRelease(ctx, c, d); err != nil {
				return err
			}
			updated := make(map[*member]protocol.Capacity)
			for id, m := range p.members {
				for _, r := range c.Residents {
					if id.Source == protocol.Resident && id.ID == r.ID {
						if m.Latest != nil {
							cap, err := session.Capacity(r.Capacity, m.Latest.Offer)
							if err != nil {
								return err
							}
							updated[m] = cap
						}
					}
				}
			}
			for _, r := range c.Residents {
				if m := p.members[protocol.WorkerID{Pool: q.Pool, Source: protocol.Resident, ID: r.ID}]; m != nil {
					m.maximum = r.Capacity
					if cap, ok := updated[m]; ok {
						m.capacity = cap
					}
				}
			}
		}
		p.config, p.deps = c, d
		p.restoreCapacity()
		p.nextReview = time.Time{}
		l.current = p
		retired := make(chan struct{})
		close(retired)
		result.Done = retired
		return nil
	})
	return result, err
}

func (e *runtime) RemovePool(ctx context.Context, id protocol.Pool) error {
	return e.onPool(ctx, id, false, func(l *poolLoop) error {
		p := l.current
		if p == nil || !time.Now().Before(p.lease.ExpiresAt) {
			return errPool
		}
		for _, n := range p.snapshot.Notifications {
			if n.DeliveredAt.IsZero() {
				return errOwnership
			}
		}
		if len(p.members) > 0 || len(p.config.Residents) > 0 {
			return errPool
		}
		for _, n := range p.snapshot.Nodes {
			if n.Phase != state.Ended {
				return errOwnership
			}
		}
		if err := p.store.Release(ctx, p.lease); err != nil {
			return errOwnership
		}
		l.current = nil
		return nil
	})
}

func (p *pool) provider(scope provider.Scope) provider.Provider {
	for _, b := range p.deps.Providers {
		if b.Profile.Scope == scope && (b.ValidUntil.IsZero() || time.Now().Before(b.ValidUntil)) {
			return b.Provider
		}
	}
	return nil
}

// 首次启动与失租接管必须走同一套范围和兼容性校验。旧会话只用于身份核对。
func acquirePool(ctx context.Context, store state.Store, cfg Config, c PoolConfig, d PoolDependencies, events chan<- Event) (*pool, error) {
	q := c.Routing.Queue
	lease, err := store.Acquire(ctx, q.Pool, cfg.ControllerID, cfg.Timing.LeaseDuration)
	if err != nil {
		return nil, errOwnership
	}
	ok := false
	defer func() {
		if !ok {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.Timing.ShutdownTimeout)
			defer cancel()
			_ = store.Release(cleanup, lease)
		}
	}()
	if lease.Pool != q.Pool || lease.Holder != cfg.ControllerID || lease.Epoch == 0 || !lease.ExpiresAt.After(time.Now()) {
		return nil, errOwnership
	}
	snap, err := store.Read(ctx, q.Pool)
	if err != nil || snap.Pool != q.Pool || snap.QueueScope != "" && snap.QueueScope != q.Scope {
		return nil, errOwnership
	}
	if d.Queue.Compatibility != nil {
		types, err := d.Queue.Compatibility.UnfinishedTypes(ctx, q)
		if err != nil || !covers(c, types) {
			return nil, errOwnership
		}
	}
	p := &pool{config: c, deps: d, events: events, lease: lease, store: store, snapshot: snap, policy: cfg.Timing, versions: cfg.Versions,
		members: make(map[protocol.WorkerID]*member), boots: make(map[protocol.WorkerID]map[string]bool), pending: make(map[string]protocol.Capacity)}
	if snap.QueueScope == "" {
		if err = p.commit(ctx, state.Change{QueueChange: &state.QueueChange{To: q.Scope, OperationID: protocol.NewID()}}); err != nil {
			return nil, err
		}
	}
	if !lease.ExpiresAt.After(time.Now()) {
		return nil, errOwnership
	}
	ok = true
	return p, nil
}
