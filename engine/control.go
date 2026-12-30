package engine

import (
	"context"
	"slices"
	"time"

	"github.com/hwwadmin/yomi-spot/deploy"
	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

func (m *member) matches(i Identity, id protocol.Session) bool {
	if id != m.ID || i.Principal == "" || i.Principal != m.principal {
		return false
	}
	if m.instance == nil {
		return i.Instance == nil
	}
	return i.Instance != nil && *i.Instance == *m.instance
}

func (p *pool) owned(ctx context.Context, n state.Node) bool { return p.verified(ctx, n, false) }
func (p *pool) verified(ctx context.Context, n state.Node, allowStopped bool) bool {
	return p.verifyOwner(ctx, n, allowStopped) == nil
}

// 读取延迟与明确拒绝分开。两者均不得产生会话、许可或云写入。
func (p *pool) verifyOwner(ctx context.Context, n state.Node, allowStopped bool) error {
	cloud := p.provider(n.Scope)
	if cloud == nil || n.Instance == nil || n.Owner.Pool != p.lease.Pool {
		return errOwnership
	}
	inventory, batched := p.registrationFacts[*n.Instance]
	if !batched {
		err := p.waitIO(func() error {
			var err error
			inventory, err = cloud.Observe(ctx, []protocol.InstanceID{*n.Instance})
			return err
		})
		if err != nil {
			return protocol.ErrUnavailable
		}
	}
	if !inventory.Complete || inventory.ObservedAt.IsZero() || inventory.ObservedAt.Before(n.ObservedAt) || len(inventory.Instances) == 0 {
		return protocol.ErrUnavailable
	}
	x := inventory.Instances[0]
	if len(inventory.Instances) != 1 || x.Instance != *n.Instance || x.Owner != nil && *x.Owner != n.Owner {
		return errOwnership
	}
	if x.State != provider.Running && !(allowStopped && x.State == provider.Stopped) {
		if x.State == provider.Provisioning || x.State == provider.InstanceUnknown {
			return protocol.ErrUnavailable
		}
		return errOwnership
	}
	if x.Owner == nil {
		return protocol.ErrUnavailable
	}
	return nil
}

func (p *pool) identify(ctx context.Context, i Identity, r protocol.Registration) (protocol.WorkerID, protocol.Capacity, error) {
	id := protocol.WorkerID{Pool: r.Pool, Source: r.Source, ID: r.ResidentID}
	if i.Principal != "" && r.Source == protocol.Resident && r.Instance == nil && i.Instance == nil {
		for _, x := range p.config.Residents {
			if x.ID == r.ResidentID && x.Principal == i.Principal {
				return id, x.Capacity, nil
			}
		}
	}
	if i.Principal != "" && r.Source == protocol.Spot && r.ResidentID == "" && i.Instance != nil && r.Instance != nil && *i.Instance == *r.Instance && p.config.Spot != nil {
		d := p.config.Spot.Deployment
		if d.Artifact.Build != r.Build || d.Artifact.Build.DeploymentID != "" && (r.Versions.Min > d.Artifact.Versions.Max || r.Versions.Max < d.Artifact.Versions.Min) {
			return id, protocol.Capacity{}, errOwnership
		}
		for _, feature := range d.RequiredFeatures {
			if !slices.Contains(r.Features, feature) {
				return id, protocol.Capacity{}, errOwnership
			}
		}
		scope := provider.Scope{Provider: i.Instance.Provider, Account: i.Instance.Account, Region: i.Instance.Region}
		waiting := false
		for _, n := range p.snapshot.Nodes {
			// 创建回执丢失时，先等对账建立绑定。禁止按来访者自报的实例认领占位。
			if n.Instance == nil && n.Phase == state.Creating && n.Scope == scope && p.deploymentID(n) == r.Build.DeploymentID && time.Now().Before(n.ReservedAt.Add(d.ReadyTimeout)) {
				waiting = true
			}
			if n.Instance == nil || *n.Instance != *i.Instance || n.Phase == state.Ended {
				continue
			}
			cap, ok := p.pending[n.Owner.NodeID]
			if !ok || n.Phase == state.Terminating || p.deploymentID(n) != r.Build.DeploymentID || n.AnomalyCode == "spot_interrupted" || p.startupFailure(n, time.Now()) != "" {
				return id, cap, errOwnership
			}
			if err := p.verifyOwner(ctx, n, false); err != nil {
				return id, cap, err
			}
			if p.startupFailure(n, time.Now()) != "" {
				return id, cap, errOwnership
			}
			id.ID = n.Owner.NodeID
			return id, cap, nil
		}
		if waiting {
			return id, protocol.Capacity{}, protocol.ErrUnavailable
		}
	}
	return id, protocol.Capacity{}, errOwnership
}

func (p *pool) latestSession(id protocol.WorkerID) state.Session {
	var last state.Session
	for _, s := range p.snapshot.Sessions {
		if s.ID.Worker == id && s.ID.Generation > last.ID.Generation {
			last = s
		}
	}
	return last
}

func (e *runtime) Register(ctx context.Context, i Identity, r protocol.Registration) (protocol.Registered, error) {
	var reply protocol.Registered
	var instance *protocol.InstanceID
	if r.Source == protocol.Spot && i.Principal != "" && i.Instance != nil && r.Instance != nil && *i.Instance == *r.Instance {
		instance = i.Instance
	}
	err := e.withSession(ctx, r.Pool, instance, func(p *pool) error {
		v, ok := p.versions.Negotiate(r.Versions)
		mode := p.config.Claims.Mode
		if !ok || r.BootID == "" || r.HeartbeatInterval <= 0 || r.HeartbeatInterval >= p.policy.HeartbeatTimeout || r.HeartbeatInterval >= p.policy.PermitDuration ||
			!session.Supports(r.Claims, p.config.Routing.Queue.Scope, mode) {
			return session.ErrInvalid
		}
		id, maximum, err := p.identify(ctx, i, r)
		if err != nil {
			return err
		}
		cap, err := session.Capacity(maximum, r.Offer)
		if err != nil {
			return err
		}
		m := p.members[id]
		if m != nil && m.ID.BootID == r.BootID {
			if !m.matches(i, m.ID) || m.build != r.Build {
				return session.ErrInvalid
			}
		} else {
			intent := protocol.Run
			if r.Previous != nil {
				prev := p.latestSession(id)
				if m != nil || prev.ID != *r.Previous || prev.ID.Scope != p.config.Routing.Queue.Scope || !prev.DepartedAt.IsZero() || !prev.InvalidatedAt.IsZero() || prev.Build != r.Build {
					return session.ErrInvalid
				}
				if prev.RequestedIntent != "" {
					intent = prev.RequestedIntent
				}
			}
			// 同批旧代可能已从私有快照移出、尚未写入归档索引。
			if p.staged != nil && slices.ContainsFunc(p.staged.Sessions, func(s state.Session) bool {
				return s.ID.Worker == id && s.ID.BootID == r.BootID
			}) {
				return session.ErrInvalid
			}
			gen := uint64(1)
			for _, s := range p.snapshot.Sessions {
				if s.ID.Worker == id {
					gen = max(gen, s.ID.Generation+1)
					if s.ID.BootID == r.BootID {
						return session.ErrInvalid
					}
				}
			}
			if m != nil {
				gen = max(gen, m.ID.Generation+1)
			}
			if id.Source == protocol.Resident && p.snapshot.LatestResidentOnly && gen > 1 {
				archive, ok := p.store.(state.SessionArchive)
				if !ok {
					return protocol.ErrUnavailable
				}
				used, err := archive.ResidentBootUsed(ctx, id, r.BootID)
				if err != nil {
					return protocol.ErrUnavailable
				}
				if used {
					return session.ErrInvalid
				}
			}
			sid := protocol.Session{Scope: p.config.Routing.Queue.Scope, Worker: id, ID: protocol.NewID(), Generation: gen, BootID: r.BootID}
			if id.Source == protocol.Spot && p.retiring(id.ID) {
				intent = protocol.Drain
			}
			cmd := protocol.Command{Session: sid, Version: 1, Intent: intent}
			if (p.snapshot.Pause.Claims || p.maintained(id)) && intent == protocol.Run && id.Source == protocol.Resident {
				cmd.Intent = protocol.Pause
			}
			m = &member{Current: session.Current{ID: sid, Issued: cmd, Claims: r.Claims, Mode: mode, ReceivedAt: time.Now()}, principal: i.Principal,
				maximum: maximum, capacity: cap, build: r.Build, intent: intent, heartbeatInterval: r.HeartbeatInterval}
			if i.Instance != nil {
				x := *i.Instance
				m.instance = &x
			}
			rec := state.Session{ID: sid, Build: r.Build, Phase: protocol.Registering, RequestedIntent: intent, CommandVersion: 1}
			if err := p.recordSession(ctx, rec); err != nil {
				return err
			}

			p.members[id] = m
			p.reviewSoon()
		}
		reply = protocol.Registered{Version: v, Mode: m.Mode, Session: m.ID, Command: m.Issued.Clone()}
		if r.Source == protocol.Spot {
			reply.Features = slices.Clone(p.config.Spot.Deployment.RequiredFeatures)
		}
		return nil
	})
	if err != nil {
		return protocol.Registered{}, err
	}
	return reply, nil
}

func (e *runtime) Heartbeat(ctx context.Context, i Identity, h protocol.Heartbeat) (protocol.Command, error) {
	var cmd protocol.Command
	handle := func(p *pool) error {
		m := p.members[h.Session.Worker]
		if m == nil && h.Session.ID != "" && h.Session.Scope == p.config.Routing.Queue.Scope {
			last := p.latestSession(h.Session.Worker)
			if last.ID == h.Session && last.DepartedAt.IsZero() && last.InvalidatedAt.IsZero() {
				// 只有校验过的原身份才能发起恢复。正式注册还会重新核实云端归属。
				id := h.Session.Worker
				if id.Source == protocol.Resident && i.Instance == nil && slices.ContainsFunc(p.config.Residents, func(r Resident) bool { return r.ID == id.ID && r.Principal == i.Principal }) {
					return protocol.ErrRegisterRequired
				}
				if id.Source == protocol.Spot && i.Principal != "" && i.Instance != nil {
					for _, n := range p.snapshot.Nodes {
						if n.Owner.NodeID == id.ID && n.Instance != nil && *n.Instance == *i.Instance && n.Phase != state.Ended && n.Phase != state.Terminating && n.AnomalyCode != "spot_interrupted" {
							return protocol.ErrRegisterRequired
						}
					}
				}
			}
		}
		if m == nil || !m.matches(i, h.Session) {
			return session.ErrInvalid
		}
		cap, err := session.Capacity(m.maximum, h.Offer)
		if err != nil {
			return err
		}
		at := time.Now()
		initial := m.Latest == nil || m.Latest.Phase != h.Phase
		changedReason := m.Latest == nil || h.ReasonCode != m.Latest.ReasonCode
		if err = m.Accept(h, at); err != nil {
			return err
		}
		if h.Applied.Version == m.Issued.Version {
			m.unackedSince = time.Time{}
			if m.Issued.Intent == protocol.Run && h.Phase == protocol.Ready {
				m.resumeUntil = time.Time{}
			}
		}
		if h.Phase != protocol.Checking {
			m.checkingSince = time.Time{}
		} else if m.checkingSince.IsZero() {
			m.checkingSince = at
		}
		m.capacity = cap
		if metrics := metricSnapshot(h.Metrics); len(metrics) > 0 {
			m.metrics = metrics
			m.metricsAt = at
		}
		if p.events != nil && (initial || len(h.Metrics) > 0 || changedReason) {
			p.emit(Event{Code: "heartbeat", Worker: m.ID.Worker, Phase: h.Phase, ReasonCode: h.ReasonCode, Metrics: slices.Clone(h.Metrics)})
		}
		if m.instance != nil && h.Phase == protocol.Ready && h.Interruption == nil && m.intent == protocol.Run {
			for _, n := range p.snapshot.Nodes {
				if n.Owner.NodeID == m.ID.Worker.ID && n.Phase == state.Deploying {
					if p.startupFailure(n, at) != "" {
						m.intent = protocol.Stop
						m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Stop}
						p.nextReview = time.Time{}
						break
					}
					n.Phase, n.ReadyAt = state.Ready, at
					if p.staged != nil {
						p.staged.Nodes = append(p.staged.Nodes, n)
						p.snapshot.Apply(state.Change{Nodes: []state.Node{n}})
					} else if err := p.commit(ctx, state.Change{Nodes: []state.Node{n}}); err != nil {
						return err
					}
					break
				}
			}
		}
		if h.Interruption != nil && m.instance != nil {
			m.InstalledGrant = nil
			if m.Issued.Intent != protocol.Stop {
				m.Issued = protocol.Command{Session: m.ID, Version: m.Issued.Version + 1, Intent: protocol.Stop}
			}
			m.intent = protocol.Stop
			for _, n := range p.snapshot.Nodes {
				if n.Owner.NodeID == m.ID.Worker.ID && n.Phase != state.Ended && n.AnomalyCode != "spot_interrupted" {
					n.AnomalyCode = "spot_interrupted"
					if err := p.commit(ctx, state.Change{Nodes: []state.Node{n}}); err != nil {
						return err
					}
					break
				}
			}
			initial = true
		}
		if h.Applied.Drained && h.Applied.Version == m.Issued.Version {
			if m.idleSince.IsZero() {
				m.idleSince = at
			}
		} else {
			m.idleSince = time.Time{}
		}
		if h.Interruption != nil {
			p.nextReview = time.Time{}
		} else if initial {
			p.reviewSoon()
		}
		cmd = m.Issued.Clone()
		return nil
	}
	if err := e.heartbeat(ctx, h, handle); err != nil {
		return protocol.Command{}, err
	}
	return cmd, nil
}

func (e *runtime) Leave(ctx context.Context, i Identity, d protocol.Departure) error {
	return e.withSession(ctx, d.Session.Worker.Pool, nil, func(p *pool) error {
		m := p.members[d.Session.Worker]
		if m == nil || !m.matches(i, d.Session) || d.Sequence == 0 || m.Latest != nil && d.Sequence <= m.Latest.Sequence {
			return session.ErrInvalid
		}
		last := p.latestSession(d.Session.Worker)
		if last.ID == d.Session && last.InvalidatedAt.IsZero() {
			last.DepartedAt = time.Now()
			if err := p.recordSession(ctx, last); err != nil {
				return err
			}
		}
		delete(p.members, d.Session.Worker)
		p.reviewSoon()
		return nil
	})
}

func (e *runtime) ReportDeployment(ctx context.Context, i Identity, r deploy.Report) error {
	if i.Principal == "" || i.Instance == nil || *i.Instance != r.Instance || r.ObservedAt.IsZero() || r.ObservedAt.After(time.Now()) {
		return errOwnership
	}
	var ids []protocol.Pool
	if err := dispatch(ctx, e.done, e.calls, func() error {
		for id := range e.pools {
			ids = append(ids, id)
		}
		return nil
	}); err != nil {
		return err
	}
	for _, id := range ids {
		found := false
		err := e.withPool(ctx, id, func(p *pool) error {
			if p.config.Spot == nil || p.config.Spot.Deployment.Artifact.Build.DeploymentID != r.DeploymentID {
				return nil
			}
			for _, n := range p.snapshot.Nodes {
				if n.Phase != state.Deploying || n.Instance == nil || *n.Instance != r.Instance || !p.owned(ctx, n) {
					continue
				}
				found = true
				if !r.ValidAfter(n.Deployment) || p.deploymentID(n) != r.DeploymentID || r.ObservedAt.Before(n.ReservedAt) {
					return session.ErrInvalid
				}
				n.Deployment = &r
				if r.FailureCode != "" {
					p.nextReview = time.Time{}
				}
				return p.commit(ctx, state.Change{Nodes: []state.Node{n}})
			}
			return nil
		})
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if found {
			return err
		}
	}
	return errOwnership
}

func (p *pool) ordered() []*member {
	out := make([]*member, 0, len(p.members))
	for _, m := range p.members {
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b *member) int {
		if a.ID.Worker.Source != b.ID.Worker.Source {
			if a.ID.Worker.Source == protocol.Resident {
				return -1
			}
			return 1
		}
		if a.ID.Worker.ID < b.ID.Worker.ID {
			return -1
		}
		if a.ID.Worker.ID > b.ID.Worker.ID {
			return 1
		}
		return 0
	})
	return out
}
