package testkit

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

var errRejected = errors.New("testkit rejected request")

// Local 将宿主已核验的身份传到嵌入式控制入口。
type Local struct {
	Control  engine.Control
	Identity engine.Identity
}

func (l Local) Register(ctx context.Context, r protocol.Registration) (protocol.Registered, error) {
	return l.Control.Register(ctx, l.Identity, r)
}
func (l Local) Heartbeat(ctx context.Context, h protocol.Heartbeat) (protocol.Command, error) {
	return l.Control.Heartbeat(ctx, l.Identity, h)
}
func (l Local) Leave(ctx context.Context, d protocol.Departure) error {
	return l.Control.Leave(ctx, l.Identity, d)
}

type Guest struct{ ID protocol.InstanceID }

func (g Guest) Identity(context.Context) (protocol.InstanceID, error) { return g.ID, nil }

// Store 仅供单池本地测试，模拟版本检查和租约。
type Store struct {
	mu     sync.Mutex
	snap   state.Snapshot
	lease  state.Lease
	Writes atomic.Int64
}

func (s *Store) Acquire(_ context.Context, p protocol.Pool, holder string, ttl time.Duration) (state.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lease.ExpiresAt.After(time.Now()) || s.snap.Pool.Name != "" && s.snap.Pool != p {
		return state.Lease{}, errRejected
	}
	s.snap.Pool = p
	s.lease = state.Lease{Pool: p, Holder: holder, Epoch: s.lease.Epoch + 1, ExpiresAt: time.Now().Add(ttl)}
	return s.lease, nil
}
func (s *Store) Renew(_ context.Context, l state.Lease, ttl time.Duration) (state.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l != s.lease || !l.ExpiresAt.After(time.Now()) {
		return state.Lease{}, errRejected
	}
	s.lease.ExpiresAt = time.Now().Add(ttl)
	return s.lease, nil
}
func (s *Store) Release(_ context.Context, l state.Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if l != s.lease {
		return errRejected
	}
	s.lease.ExpiresAt = time.Time{}
	return nil
}
func (s *Store) Read(_ context.Context, p protocol.Pool) (state.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snap.Pool != p {
		return state.Snapshot{}, errRejected
	}
	copy := s.snap
	copy.ResidentMaintenance = maps.Clone(s.snap.ResidentMaintenance)
	copy.Nodes = slices.Clone(s.snap.Nodes)
	copy.Sessions = slices.Clone(s.snap.Sessions)
	copy.Operations = slices.Clone(s.snap.Operations)
	copy.Purchases = slices.Clone(s.snap.Purchases)
	copy.Notifications = slices.Clone(s.snap.Notifications)
	return copy, nil
}
func (s *Store) Commit(_ context.Context, c state.Change) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.Lease != s.lease || !s.lease.ExpiresAt.After(time.Now()) || s.snap.Revision != c.ExpectedRevision {
		return 0, errRejected
	}
	if q := c.QueueChange; q != nil {
		if q.From != s.snap.QueueScope {
			return 0, errRejected
		}
		s.snap.QueueScope, s.snap.QueueOperationID = q.To, q.OperationID
	}
	s.Writes.Add(1)
	s.snap.Revision++
	s.snap.Apply(c)
	return s.snap.Revision, nil
}

type Cloud struct {
	mu                  sync.Mutex
	instances           map[protocol.InstanceID]provider.Owner
	Creates, Terminates atomic.Int64
}

func (c *Cloud) Validate(provider.Profile) error { return nil }
func (c *Cloud) Create(_ context.Context, r provider.CreateRequest) (provider.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := protocol.InstanceID{Provider: r.Scope.Provider, Account: r.Scope.Account, Region: r.Scope.Region, ID: r.Owner.NodeID}
	if c.instances == nil {
		c.instances = make(map[protocol.InstanceID]provider.Owner)
	}
	c.instances[id] = r.Owner
	c.Creates.Add(1)
	return provider.Result{Status: provider.Confirmed, Instance: &id}, nil
}
func (c *Cloud) Observe(_ context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inv := provider.Inventory{Complete: true, ObservedAt: time.Now()}
	for _, id := range ids {
		if o, ok := c.instances[id]; ok {
			inv.Instances = append(inv.Instances, provider.Observation{Owner: &o, Instance: id, State: provider.Running})
		}
	}
	return inv, nil
}
func (c *Cloud) Discover(_ context.Context, f provider.Filter) (provider.Inventory, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inv := provider.Inventory{Complete: true, ObservedAt: time.Now()}
	for id, o := range c.instances {
		if id.Account == f.Scope.Account && id.Provider == f.Scope.Provider && id.Region == f.Scope.Region && o.Pool == f.Pool && (f.CreateOperationID == "" || o.CreateOperationID == f.CreateOperationID) {
			inv.Instances = append(inv.Instances, provider.Observation{Owner: &o, Instance: id, State: provider.Running})
		}
	}
	return inv, nil
}
func (c *Cloud) Terminate(_ context.Context, r provider.TerminateRequest) (provider.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.instances[r.Instance] != r.Owner {
		return provider.Result{Status: provider.Rejected}, errRejected
	}
	delete(c.instances, r.Instance)
	c.Terminates.Add(1)
	return provider.Result{Status: provider.Confirmed}, nil
}
