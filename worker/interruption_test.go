package worker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

func TestInterruptionBeforeStartup(t *testing.T) {
	for _, duringPrepare := range []bool{false, true} {
		s, c := &interrupted{}, &control{}
		s.started.Store(!duringPrepare)
		prepared := false
		err := New().Run(t.Context(), Bindings{Control: c, Tasks: s, Guest: s, Config: Config{Source: protocol.Spot, Pool: protocol.Pool{Namespace: "test", Name: "pool"}},
			Module:   Module{Prepare: func(context.Context) error { prepared = true; s.started.Store(true); return nil }},
			Handlers: []Binding{Bind(number, func(context.Context, int) (int, error) { return 0, nil })}})
		if !errors.Is(err, ErrInterrupted) || prepared != duringPrepare || c.left != duringPrepare || s.claimed {
			t.Fatal(err, prepared, c.left, s.claimed)
		}
		if duringPrepare && (len(c.messages) != 1 || c.messages[0].Interruption == nil || !c.messages[0].Applied.ClaimsStopped) {
			t.Fatal("missing startup interruption report")
		}
	}
}

type blockedHeartbeat struct {
	control
	busy   chan struct{}
	resume chan struct{}
	signal *interrupted
}

func (c *blockedHeartbeat) Heartbeat(ctx context.Context, h protocol.Heartbeat) (protocol.Command, error) {
	if h.Interruption == nil {
		select {
		case <-c.busy:
			c.signal.started.Store(true)
			select {
			case <-c.resume:
			case <-ctx.Done():
				return protocol.Command{}, ctx.Err()
			}
		default:
		}
	}
	return c.control.Heartbeat(ctx, h)
}

func TestInterruptionDuringBlockedHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &interrupted{}
		c := &blockedHeartbeat{busy: make(chan struct{}), resume: make(chan struct{}), signal: s}
		b := Bind(number, func(ctx context.Context, n int) (int, error) {
			close(c.busy)
			<-ctx.Done()
			return 0, ctx.Err()
		})
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- New().Run(ctx, Bindings{Control: c, Tasks: s, Guest: s, Config: Config{Source: protocol.Spot, Pool: protocol.Pool{Namespace: "test", Name: "pool"},
				Timing: Timing{ControlTimeout: 500 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond, InterruptionInterval: 20 * time.Millisecond}}, Handlers: []Binding{b}})
		}()
		time.Sleep(90 * time.Millisecond)
		synctest.Wait()
		if !s.released || !s.started.Load() || s.result.Outcome != "" {
			t.Error("interrupt did not return execution before heartbeat completed")
		}
		close(c.resume)
		if err := <-done; !errors.Is(err, ErrInterrupted) || !c.left || c.messages[len(c.messages)-1].Interruption == nil {
			t.Fatal(err)
		}
	})
}
