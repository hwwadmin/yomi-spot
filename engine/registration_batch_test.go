package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

type inventoryBatch struct {
	provider.Provider
	calls, instances int
	inv              provider.Inventory
}

type readyStore struct {
	state.Store
	writes int
}

func (s *readyStore) Renew(_ context.Context, l state.Lease, _ time.Duration) (state.Lease, error) {
	return l, nil
}

func (s *readyStore) Read(_ context.Context, key protocol.Pool) (state.Snapshot, error) {
	return state.Snapshot{Pool: key}, nil
}

func (s *readyStore) Commit(_ context.Context, c state.Change) (uint64, error) {
	s.writes++
	if s.writes == 1 {
		return 0, errors.New("ready write failed")
	}
	return c.ExpectedRevision + 1, nil
}

func TestReadyBatchRollbackAndSameSequenceRetry(t *testing.T) {
	store := &readyStore{}
	key := protocol.Pool{Namespace: "tenant", Name: "cpu"}
	id := protocol.WorkerID{Pool: key, Source: protocol.Spot, ID: "node"}
	instance := protocol.InstanceID{ID: "vm"}
	sid := protocol.Session{Worker: id, ID: "session"}
	typ := protocol.TaskType{Name: "job", InputVersion: "1", OutputVersion: "1"}
	m := &member{principal: "owner", instance: &instance, intent: protocol.Run,
		Current: session.Current{ID: sid, Issued: protocol.Command{Session: sid, Version: 1, Intent: protocol.Run}},
		maximum: protocol.Capacity{Slots: 1, Routes: []protocol.Route{{Queue: "q", Type: typ}}}}
	p := &pool{store: store, lease: state.Lease{Pool: key, ExpiresAt: time.Now().Add(time.Minute)},
		policy:  Timing{OperationTimeout: time.Second, LeaseDuration: time.Minute},
		members: map[protocol.WorkerID]*member{id: m}, snapshot: state.Snapshot{Nodes: []state.Node{
			{Owner: provider.Owner{Pool: key, NodeID: id.ID}, Phase: state.Deploying, Instance: &instance},
		}}}
	l := &poolLoop{current: p, beats: make(chan func(bool)), sessions: make(chan sessionCall)}
	e := runtime{calls: make(chan func()), pools: map[protocol.Pool]*poolLoop{key: l}}
	h := protocol.Heartbeat{Session: sid, Sequence: 1, Phase: protocol.Ready, Offer: protocol.Offer{Slots: 1, Types: []protocol.TaskType{typ}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go func() {
		for {
			select {
			case f := <-e.calls:
				f()
			case beat := <-l.beats:
				beat(false)
			case c := <-l.sessions:
				l.sessionsBatch(ctx, Config{Timing: Timing{OperationTimeout: time.Second}}, c)
			case <-ctx.Done():
				return
			}
		}
	}()
	who := Identity{Principal: "owner", Instance: &instance}
	if c, err := e.Heartbeat(ctx, who, h); !errors.Is(err, errOwnership) || c.Version != 0 || p.members[id].Latest != nil || p.snapshot.Nodes[0].Phase != state.Deploying {
		t.Fatal("uncommitted heartbeat became visible", c, err)
	}
	if c, err := e.Heartbeat(ctx, who, h); err != nil || c.Version != 1 || p.members[id].Latest == nil || p.snapshot.Nodes[0].Phase != state.Ready || store.writes != 2 {
		t.Fatal("could not retry ready", c, err)
	}
}

func (c *inventoryBatch) Observe(_ context.Context, ids []protocol.InstanceID) (provider.Inventory, error) {
	c.calls++
	c.instances += len(ids)
	return c.inv, nil
}

func TestRegistrationBatchOwnership(t *testing.T) {
	key := protocol.Pool{Namespace: "tenant", Name: "cpu"}
	scope := provider.Scope{Provider: "sim", Account: "a", Region: "eu"}
	now := time.Now()
	first := protocol.InstanceID{Provider: "sim", Account: "a", Region: "eu", ID: "first"}
	second := first
	second.ID = "second"
	n := state.Node{Owner: provider.Owner{Pool: key, NodeID: "a"}, Instance: &first, Scope: scope, Phase: state.Deploying, ObservedAt: now}
	m := n
	m.Owner.NodeID, m.Instance = "b", &second
	one := provider.Observation{Instance: first, Owner: &n.Owner, State: provider.Running}
	two := provider.Observation{Instance: second, Owner: &m.Owner, State: provider.Running}
	cloud := &inventoryBatch{inv: provider.Inventory{Complete: true, ObservedAt: now, Instances: []provider.Observation{two, one}}}
	p := pool{lease: state.Lease{Pool: key}, deps: PoolDependencies{Providers: []ProviderBinding{{Provider: cloud, Profile: provider.Profile{Scope: scope}}}}, snapshot: state.Snapshot{Nodes: []state.Node{n, m}}}
	batch := []sessionCall{{ctx: t.Context(), instance: &first}, {ctx: t.Context(), instance: &first}, {ctx: t.Context(), instance: &second}}
	verify := func() error {
		shadow := p
		shadow.registrationFacts = p.registrationBatch(t.Context(), batch)
		return shadow.verifyOwner(t.Context(), n, false)
	}
	if err := verify(); err != nil || cloud.calls != 1 || cloud.instances != 2 {
		t.Fatal(err, cloud.calls, cloud.instances)
	}
	cloud.inv.Instances = []provider.Observation{one, one}
	if err := verify(); !errors.Is(err, errOwnership) {
		t.Fatal("duplicate was accepted", err)
	}
	cloud.inv.Instances = []provider.Observation{two}
	if err := verify(); !errors.Is(err, protocol.ErrUnavailable) {
		t.Fatal("missing was accepted", err)
	}
	cloud.inv.Instances = []provider.Observation{one, two}
	cloud.inv.ObservedAt = now.Add(-time.Second)
	if err := verify(); !errors.Is(err, protocol.ErrUnavailable) {
		t.Fatal("stale was accepted", err)
	}
	cloud.inv.ObservedAt, cloud.inv.Complete = now, false
	if err := verify(); !errors.Is(err, protocol.ErrUnavailable) {
		t.Fatal("incomplete was accepted", err)
	}
	cloud.inv.Complete = true
	cloud.inv.Instances[0].Owner = &m.Owner
	if err := verify(); !errors.Is(err, errOwnership) {
		t.Fatal("foreign identity was accepted", err)
	}
}
