package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

type gatedSource struct {
	interrupted
	calls  atomic.Int32
	commit chan struct{}
}

func (s *gatedSource) Claim(ctx context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	s.calls.Add(1)
	return s.minimal.Claim(ctx, r)
}
func (s *gatedSource) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	select {
	case <-s.commit:
		return s.minimal.Commit(ctx, c)
	case <-ctx.Done():
		return task.Unknown, ctx.Err()
	}
}

func TestShutdownWaitsForCommitAndCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := New()
		if err := w.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		s, c := &gatedSource{commit: make(chan struct{})}, &control{}
		start, finish, cleanup := make(chan struct{}), make(chan struct{}), make(chan struct{})
		b := Bind(number, func(ctx context.Context, n int) (int, error) {
			child, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			x, ok := ExecutionFrom(child)
			if !ok || x.TaskID != "t" || x.AttemptID != "attempt" || x.TryReport(child, task.Progress{}) {
				t.Error("invalid metadata")
			}
			close(start)
			select {
			case <-finish:
				return n * n, nil
			case <-ctx.Done():
				t.Error("premature cancellation")
				return 0, ctx.Err()
			}
		})
		cfg := Config{Source: protocol.Resident, ResidentID: "one", Pool: protocol.Pool{Namespace: "test", Name: "cpu"}, Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}}
		done := make(chan error, 3)
		go func() {
			done <- w.Run(t.Context(), Bindings{Config: cfg, Tasks: s, Control: c, Handlers: []Binding{b}, Module: Module{Cleanup: func(context.Context) error { <-cleanup; return nil }}})
		}()
		<-start
		for range 2 {
			go func() { done <- w.Shutdown(t.Context()) }()
		}
		time.Sleep(45 * time.Millisecond)
		synctest.Wait()
		last := c.messages[len(c.messages)-1]
		if !last.Applied.ClaimsStopped || last.Phase == protocol.Ready || last.Occupied.Executing != 1 {
			t.Fatal(last)
		}
		close(finish)
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if len(done) > 0 || c.messages[len(c.messages)-1].Occupied.Committing != 1 {
			t.Fatal("did not wait for commit")
		}
		close(s.commit)
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if len(done) > 0 || !c.left || s.calls.Load() != 1 || string(s.result.Output) != "25" {
			t.Fatal("did not wait for cleanup", s.calls.Load())
		}
		close(cleanup)
		for range 3 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestRunManaged(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s, c := &interrupted{}, &control{}
			started := make(chan struct{})
			cleaned := false
			cfg := Config{Source: protocol.Resident, ResidentID: "one", Pool: protocol.Pool{Namespace: "test", Name: "cpu"}, Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}}
			b := Bindings{Config: cfg, Control: c, Tasks: s, Module: Module{Cleanup: func(context.Context) error { cleaned = true; return nil }}, Handlers: []Binding{Bind(number, func(ctx context.Context, n int) (int, error) {
				close(started)
				if timeout {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				time.Sleep(20 * time.Millisecond)
				return n, ctx.Err()
			})}}
			done := make(chan error, 1)
			go func() { done <- RunManaged(ctx, b, 50*time.Millisecond) }()
			<-started
			cancel()
			err := <-done
			if !cleaned || !c.left || timeout && (!s.released || !errors.Is(err, context.DeadlineExceeded)) || !timeout && (err != nil || s.result.Outcome != task.Succeeded) {
				t.Fatal(err, s)
			}
			if err := RunManaged(ctx, b, time.Second); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if err := RunManaged(t.Context(), b, 0); err == nil {
				t.Fatal("zero grace")
			}
		})
	}
}

func TestShutdownTimeoutReleases(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := New()
		s, c := &interrupted{}, &control{}
		start := make(chan struct{})
		b := Bind(number, func(ctx context.Context, n int) (int, error) { close(start); <-ctx.Done(); return 0, ctx.Err() })
		cfg := Config{Source: protocol.Resident, ResidentID: "one", Pool: protocol.Pool{Namespace: "test", Name: "cpu"}, Timing: Timing{HeartbeatInterval: 10 * time.Millisecond}}
		done := make(chan error, 1)
		go func() {
			done <- w.Run(t.Context(), Bindings{Config: cfg, Tasks: s, Control: c, Handlers: []Binding{b}})
		}()
		<-start
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := w.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, context.Canceled) || !s.released || !c.left || s.result.Outcome != "" {
			t.Fatal(err, s)
		}
	})
}

func TestTryReport(t *testing.T) {
	if _, ok := ExecutionFrom(t.Context()); ok {
		t.Fatal("metadata outside handler")
	}
	x := Execution{Report: func(context.Context, task.Progress) error { return ErrProgressUnavailable }}
	if x.TryReport(t.Context(), task.Progress{}) || errors.Is(ErrProgressUnavailable, context.Canceled) {
		t.Fatal("temporary failure")
	}
	x.Report = func(context.Context, task.Progress) error { return nil }
	if !x.TryReport(t.Context(), task.Progress{}) {
		t.Fatal("report")
	}
}

func TestStopDuringPrepareAndRunAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := New()
		cfg := Config{Pool: protocol.Pool{Namespace: "test", Name: "cpu"}, Source: protocol.Resident, ResidentID: "one", Timing: Timing{HeartbeatInterval: 10 * time.Millisecond, DrainBeforeExpiry: 100 * time.Millisecond}}
		s, c := &minimal{}, &control{}
		b := Bindings{Config: cfg, Control: c, Tasks: s, ValidUntil: time.Now().Add(200 * time.Millisecond), Handlers: []Binding{Bind(number, func(ctx context.Context, n int) (int, error) {
			time.Sleep(130 * time.Millisecond)
			return n, ctx.Err()
		})}}
		started := make(chan struct{})
		cleaned := false
		b.Module = Module{Prepare: func(ctx context.Context) error { close(started); <-ctx.Done(); return ctx.Err() }, Cleanup: func(context.Context) error { cleaned = true; return nil }}
		done := make(chan error, 1)
		go func() { done <- w.Run(t.Context(), b) }()
		<-started
		if err := w.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil || !cleaned || s.claimed {
			t.Fatal(err)
		}
		b.Module = Module{}
		if err := w.Run(t.Context(), b); err != nil || s.result.Outcome != task.Succeeded || !c.left || time.Now().After(b.ValidUntil) {
			t.Fatal(err, s)
		}
		if err := w.Run(t.Context(), b); err == nil {
			t.Fatal("started inside expiry drain window")
		}
	})
}
