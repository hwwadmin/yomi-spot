package engine

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine/internal/session"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
	"github.com/hwwadmin/yomi-spot/task"
)

// 只改变 Sample 的耗时。让本轮计划在采样后直接失败，排除授权写库和云端调用。
type delayedDemand struct {
	task.DemandSource
	started chan struct{}
	delay   time.Duration
}

func (s delayedDemand) Sample(context.Context, task.SampleRequest) (task.Demand, error) {
	close(s.started)
	time.Sleep(s.delay)
	return task.Demand{}, errSample
}

func TestHeartbeatDuringDemandSample(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
	}{
		{"short", 50 * time.Millisecond},
		{"long", 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				key := protocol.Pool{Namespace: "test", Name: "mixed"}
				typ := protocol.TaskType{Name: "job", InputVersion: "1", OutputVersion: "1"}
				source := delayedDemand{started: make(chan struct{}), delay: tc.delay}
				p := &pool{config: PoolConfig{Spot: &SpotConfig{}}, members: map[protocol.WorkerID]*member{},
					beats: make(chan func(bool)), lease: state.Lease{Pool: key, ExpiresAt: time.Now().Add(time.Minute)},
					policy: Timing{HeartbeatTimeout: 10 * time.Second}}
				p.deps.Queue.Demand = source
				l := &poolLoop{current: p, beats: p.beats, calls: make(chan func())}
				e := runtime{calls: make(chan func()), pools: map[protocol.Pool]*poolLoop{key: l}}
				// 两类 Worker 同时进入采样。停领和变更能力仍需等本轮计划结束。
				type probe struct {
					name string
					who  Identity
					h    protocol.Heartbeat
					wait bool
				}
				var probes []probe
				for _, name := range []string{"spot-ack", "spot-unchanged", "resident-ack", "stopped", "capacity", "drain", "expired", "wrong-owner", "stale-sequence", "restart", "wrong-instance", "interruption"} {
					id := protocol.WorkerID{Pool: key, Source: protocol.Spot, ID: name}
					who := Identity{Principal: "test", Instance: &protocol.InstanceID{ID: name}}
					if name == "resident-ack" {
						id.Source = protocol.Resident
						who.Instance = nil
					}
					sid := protocol.Session{Worker: id, ID: name, Generation: 1}
					h := protocol.Heartbeat{Session: sid, Sequence: 1, Phase: protocol.Ready, Offer: protocol.Offer{Slots: 1, Types: []protocol.TaskType{typ}}}
					h.Applied.Version = 1
					permit := &protocol.Permit{Allowance: protocol.Allowance{ExpiresAt: time.Now().Add(time.Minute)}}
					m := &member{
						principal: who.Principal, instance: who.Instance, intent: protocol.Run,
						maximum: protocol.Capacity{Slots: 1, Routes: []protocol.Route{{Queue: "q", Type: typ}}},
						Current: session.Current{ID: sid, Issued: protocol.Command{Session: sid, Version: 2, Intent: protocol.Run, Permit: permit}},
					}
					if err := m.Accept(h, time.Now()); err != nil {
						t.Fatal(err)
					}
					p.members[id] = m
					h.Sequence++
					h.Applied.Version = 2
					wait := false
					switch name {
					case "spot-unchanged":
						h.Applied.Version = 1
					case "stopped":
						h.Applied.ClaimsStopped = true
						wait = true
					case "capacity":
						h.Offer.Slots++
						wait = true
					case "drain":
						m.Issued.Intent = protocol.Drain
						m.Issued.Permit = nil
						wait = true
					case "expired":
						m.ReceivedAt = time.Now().Add(-time.Minute)
						wait = true
					case "wrong-owner":
						who.Principal = "another"
					case "stale-sequence":
						h.Sequence = 1
					case "restart", "wrong-instance":
						delete(p.members, id)
						p.snapshot.Sessions = append(p.snapshot.Sessions, state.Session{ID: sid})
						p.snapshot.Nodes = append(p.snapshot.Nodes, state.Node{Owner: provider.Owner{NodeID: name}, Instance: who.Instance, Phase: state.Ready})
						if name == "wrong-instance" {
							who.Instance = &protocol.InstanceID{ID: "different"}
						}
					case "interruption":
						h.Interruption = &protocol.Interruption{ObservedAt: time.Now()}
						wait = true
					}
					probes = append(probes, probe{name, who, h, wait})
				}
				go func() {
					for {
						select {
						case fn := <-e.calls:
							fn()
						case <-ctx.Done():
							return
						}
					}
				}()
				go func() {
					if _, _, err := p.plan(ctx); !errors.Is(err, errSample) {
						t.Error(err)
					}
					for {
						select {
						case fn := <-l.calls:
							fn()
						case beat := <-l.beats:
							beat(false)
						case <-ctx.Done():
							return
						}
					}
				}()
				<-source.started
				for _, probe := range probes {
					go func() {
						start := time.Now()
						cmd, err := e.Heartbeat(ctx, probe.who, probe.h)
						elapsed := time.Since(start)
						t.Logf("%s sample=%s heartbeat=%s", probe.name, tc.delay, elapsed)
						if probe.name == "restart" || probe.name == "wrong-instance" {
							want := protocol.ErrRegisterRequired
							if probe.name == "wrong-instance" {
								want = session.ErrInvalid
							}
							if !errors.Is(err, want) || cmd.Version != 0 || elapsed != 0 {
								t.Error(probe.name, err, cmd, elapsed)
							}
							return
						}
						if probe.name == "interruption" {
							if elapsed != tc.delay || err != nil || cmd.Intent != protocol.Stop || cmd.Permit != nil {
								t.Error(probe.name, err, cmd, elapsed)
							}
							return
						}
						if probe.name == "wrong-owner" || probe.name == "stale-sequence" {
							if !errors.Is(err, session.ErrInvalid) || cmd.Version != 0 {
								t.Error(probe.name, err, cmd)
							}
							return
						}
						want := time.Duration(0)
						if probe.wait {
							want = tc.delay
						}
						if err != nil || cmd.Version != 2 || elapsed != want {
							t.Errorf("%s waited %s, want %s, command %d, err %v", probe.name, elapsed, want, cmd.Version, err)
						}
					}()
				}
				time.Sleep(tc.delay + time.Millisecond)
				synctest.Wait()
				for _, probe := range probes {
					if probe.name == "restart" || probe.name == "wrong-instance" {
						if p.members[probe.h.Session.Worker] != nil {
							t.Error("heartbeat registered an absent worker")
						}
						continue
					}
					want := uint64(2)
					if probe.name == "wrong-owner" || probe.name == "stale-sequence" {
						want = 1
					}
					if p.members[probe.h.Session.Worker].Latest.Sequence != want {
						t.Errorf("%s sequence", probe.name)
					}
				}
			})
		})
	}
}
