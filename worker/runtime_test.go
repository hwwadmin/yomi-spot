package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type minimal struct {
	claimed bool
	result  task.Completion
}

func (s *minimal) Claim(_ context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	result := task.ClaimResult{Decision: task.NotApplied, RequestID: r.RequestID}
	if !s.claimed {
		s.claimed = true
		result.Decision = task.Applied
		result.Execution = &task.Execution{ID: task.ExecutionID{Session: r.Session, TaskID: "t", AttemptID: "attempt"}, Route: r.Routes[0], Token: []byte("secret")}
		result.Payload = &task.Payload{Input: []byte("5")}
	}
	return result, nil
}
func (s *minimal) Commit(_ context.Context, c task.Completion) (task.Decision, error) {
	s.result = c
	return task.Applied, nil
}

type control struct {
	stop     atomic.Bool
	cmd      protocol.Command
	messages []protocol.Heartbeat
	left     bool
}

func (c *control) Register(_ context.Context, r protocol.Registration) (protocol.Registered, error) {
	id := protocol.Session{Worker: protocol.WorkerID{Source: r.Source, Pool: r.Pool, ID: "one"}, Scope: "actual", BootID: r.BootID, ID: "s", Generation: 1}
	c.cmd = protocol.Command{Session: id, Intent: protocol.Run, Version: 1, Permit: &protocol.Permit{Mode: protocol.SingleSource, Allowance: protocol.Allowance{Quota: 1,
		Capacity: protocol.Capacity{Slots: 1, Routes: []protocol.Route{{Queue: "q", Type: number.Type}}}, ExpiresAt: time.Now().Add(time.Second)}}}
	return protocol.Registered{Session: id, Command: c.cmd, Mode: protocol.SingleSource, Version: 1}, nil
}
func (c *control) Heartbeat(_ context.Context, h protocol.Heartbeat) (protocol.Command, error) {
	c.messages = append(c.messages, h)
	if c.stop.Load() {
		return protocol.Command{Version: 2, Session: c.cmd.Session, Intent: protocol.Stop}, nil
	}
	return c.cmd, nil
}
func (c *control) Leave(_ context.Context, d protocol.Departure) error { c.left = true; return nil }

func TestMinimalAndMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, c := &minimal{}, &control{}
		w := New()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b := Bind(number, func(_ context.Context, n int) (int, error) { return n * n, nil })
		done := make(chan error, 1)
		go func() {
			done <- w.Run(ctx, Bindings{Control: c, Tasks: s, Handlers: []Binding{b}, Config: Config{WorkRoot: "secret", Source: protocol.Resident, ResidentID: "one", Pool: protocol.Pool{Namespace: "test", Name: "pool"},
				Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}, Tuning: Tuning{CollectInterval: 20 * time.Millisecond, MaxMetrics: 1}},
				Module: Module{Collect: func(context.Context) ([]protocol.Metric, error) {
					return []protocol.Metric{{Name: "bytes", Value: 42}, {Name: "discarded"}}, nil
				}}})
		}()
		time.Sleep(60 * time.Millisecond)
		synctest.Wait()
		if w.Update(Tuning{Slots: 2}) != nil || w.Update(Tuning{Slots: -1}) == nil {
			t.Fatal("update validation")
		}
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		c.stop.Store(true)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !c.left || string(s.result.Output) != "25" || s.result.Outcome != task.Succeeded {
			t.Fatal(s.result)
		}
		serialized, _ := json.Marshal(c.messages)
		if strings.Contains(string(serialized), "secret") || !strings.Contains(string(serialized), "bytes") || c.messages[len(c.messages)-1].Offer.Slots != 2 {
			t.Fatal(string(serialized))
		}
		if len(c.messages[2].Metrics) > 1 {
			t.Fatal(c.messages[2])
		}
	})
}

type interrupted struct {
	minimal
	released bool
	started  atomic.Bool
}

func (s *interrupted) Release(context.Context, task.Execution) (task.Decision, error) {
	s.released = true
	return task.Applied, nil
}
func (*interrupted) Identity(context.Context) (protocol.InstanceID, error) {
	return protocol.InstanceID{ID: "one", Account: "local", Provider: "test", Region: "r"}, nil
}
func (s *interrupted) Interruption(context.Context) (*protocol.Interruption, error) {
	if !s.started.Load() {
		return nil, nil
	}
	return &protocol.Interruption{ObservedAt: time.Now()}, nil
}

func TestInterruptionStopsAndReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, c := &interrupted{}, &control{}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		b := Bind(number, func(ctx context.Context, _ int) (int, error) {
			s.started.Store(true)
			<-ctx.Done()
			return 0, ctx.Err()
		})
		events := make(chan Event, 8)
		err := New().Run(ctx, Bindings{Events: events, Control: c, Tasks: s, Guest: s, Config: Config{Source: protocol.Spot, Pool: protocol.Pool{Namespace: "test", Name: "pool"},
			Timing: Timing{HeartbeatInterval: 10 * time.Millisecond, InterruptionInterval: 30 * time.Millisecond}}, Handlers: []Binding{b}})
		if !errors.Is(err, ErrInterrupted) || !s.released || s.result.Outcome != "" || !c.left || c.messages[len(c.messages)-1].Interruption == nil {
			t.Fatal(err, s)
		}
		close(events)
		var released bool
		for ev := range events {
			if ev.Code == "committed" {
				t.Fatal(ev)
			}
			if ev.Code == "released" {
				released = true
			}
		}
		if !released {
			t.Fatal("missing release event")
		}
	})
}
