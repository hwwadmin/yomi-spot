package execution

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

var route = protocol.Route{Queue: "jobs", Type: protocol.TaskType{Name: "n", InputVersion: "1", OutputVersion: "1"}}

func command() protocol.Command {
	return protocol.Command{Session: protocol.Session{Scope: "test", ID: "one", Generation: 1}, Version: 1, Intent: protocol.Run,
		Permit: &protocol.Permit{Mode: protocol.SingleSource, Allowance: protocol.Allowance{Capacity: protocol.Capacity{Slots: 1, Routes: []protocol.Route{route}}, Quota: 1, ExpiresAt: time.Now().Add(time.Minute)}}}
}

type source struct {
	claim  func(task.ClaimRequest) task.ClaimResult
	commit func(task.Completion) task.Decision
}

func (s source) Claim(_ context.Context, r task.ClaimRequest) (task.ClaimResult, error) {
	return s.claim(r), nil
}
func (s source) Commit(_ context.Context, c task.Completion) (task.Decision, error) {
	return s.commit(c), nil
}

func result(r task.ClaimRequest) task.ClaimResult {
	return task.ClaimResult{RequestID: r.RequestID, Execution: &task.Execution{ID: task.ExecutionID{Session: r.Session, TaskID: "task", AttemptID: "attempt"}, Route: route}, Payload: &task.Payload{}, Decision: task.Applied}
}

func once(fn func(task.ClaimRequest) task.ClaimResult) func(task.ClaimRequest) task.ClaimResult {
	used := false
	return func(r task.ClaimRequest) task.ClaimResult {
		if used {
			return task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}
		}
		used = true
		return fn(r)
	}
}

func start(t *testing.T, s task.TaskSource, h Handler) (*Executor, func()) {
	ctx, cancel := context.WithCancel(context.Background())
	e := New(ctx, s, h, Limits{Slots: 1, MaxPrefetch: 1, ClaimTimeout: time.Second, CommitTimeout: time.Second}, 100*time.Millisecond)
	c := command()
	c.Permit.MaxPrefetch = 1
	if err := e.Apply(ctx, c); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); e.Run(c.Session) }()
	return e, func() { cancel(); <-done }
}

func TestCancelledExecutorIgnoresLatePermit(t *testing.T) {
	e := New(t.Context(), source{}, nil, Limits{Slots: 1}, time.Second)
	c := command()
	if err := e.Apply(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	e.Cancel(t.Context())
	c.Version++
	if err := e.Apply(t.Context(), c); err != nil || !e.Snapshot().ClaimsStopped {
		t.Fatal("late grant after cancellation", err)
	}
}

type returning struct {
	source
	releases atomic.Int32
}

func (s *returning) Release(context.Context, task.Execution) (task.Decision, error) {
	if s.releases.Add(1) == 1 {
		return task.Unknown, errors.New("lost")
	}
	return task.Applied, nil
}

func TestLookupAfterStopAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var original task.ClaimRequest
		s := &returning{}
		s.claim = func(r task.ClaimRequest) task.ClaimResult {
			if original.RequestID == "" {
				original = r
				return task.ClaimResult{Decision: task.Unknown}
			}
			if !r.LookupOnly || r.RequestID != original.RequestID || r.Session != original.Session || r.Decide != nil || r.CommandVersion != 0 {
				t.Error("new authority during lookup", r)
			}
			return result(r)
		}
		e, end := start(t, s, nil)
		defer end()
		synctest.Wait()
		e.StopClaims(context.Background())
		if snap := e.Snapshot(); !snap.ClaimsStopped || len(snap.PendingClaims) != 1 || snap.Occupied.Unresolved != 1 {
			t.Fatal(snap)
		}
		time.Sleep(30 * time.Millisecond)
		if snap := e.Snapshot(); len(snap.PendingReleases) != 1 || snap.Occupied.Unresolved != 1 {
			t.Fatal(snap)
		}
		time.Sleep(20 * time.Millisecond)
		if !e.Snapshot().Occupied.Empty() || s.releases.Load() != 2 {
			t.Fatal(e.Snapshot())
		}
	})
}

type resolver struct {
	source
	attempts atomic.Int32
}

func (r *resolver) ResolveCommit(_ context.Context, id task.ExecutionID) (task.Decision, error) {
	if id.AttemptID != "attempt" {
		return task.Lost, nil
	}
	if r.attempts.Add(1) == 1 {
		return task.Unknown, nil
	}
	return task.Applied, nil
}

func TestCommitVerificationHoldsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runs, commits := 0, 0
		s := &resolver{source: source{claim: once(result), commit: func(c task.Completion) task.Decision { commits++; return task.Unknown }}}
		e, end := start(t, s, func(context.Context, task.Execution, []byte, func(context.Context, task.Progress) error) task.Completion {
			runs++
			return task.Completion{Outcome: task.Succeeded}
		})
		defer end()
		time.Sleep(25 * time.Millisecond)
		e.StopClaims(context.Background())
		if snap := e.Snapshot(); !snap.ClaimsStopped || len(snap.PendingCommits) != 1 || snap.Occupied.Unresolved != 1 {
			t.Fatal(snap)
		}
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		if !e.Snapshot().Occupied.Empty() || runs != 1 || commits != 1 || s.attempts.Load() != 2 {
			t.Fatal(runs, commits, e.Snapshot())
		}
	})
}

type leasing struct {
	source
	renew func(task.Renewal) (task.Execution, task.Decision)
}

func (s leasing) Renew(_ context.Context, r task.Renewal) (task.Execution, task.Decision, error) {
	x, d := s.renew(r)
	return x, d, nil
}

func TestRenewalAndLoss(t *testing.T) {
	for _, lost := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			attempts := 0
			var request string
			s := leasing{}
			s.claim = once(func(r task.ClaimRequest) task.ClaimResult {
				x := result(r)
				x.Execution.ExpiresAt = time.Now().Add(200 * time.Millisecond)
				x.Execution.Token = []byte("first")
				return x
			})
			s.renew = func(r task.Renewal) (task.Execution, task.Decision) {
				attempts++
				if attempts == 1 {
					request = r.RequestID
					return task.Execution{}, task.Unknown
				}
				if r.RequestID != request || string(r.Execution.Token) != "first" {
					t.Error("renewal changed")
				}
				if lost {
					return task.Execution{}, task.Lost
				}
				v := r.Execution
				v.ExpiresAt = time.Now().Add(time.Second)
				v.Token = []byte("second")
				return v, task.Applied
			}
			commits := 0
			s.commit = func(c task.Completion) task.Decision {
				commits++
				if string(c.Execution.Token) != "second" {
					t.Error("old token")
				}
				return task.Applied
			}
			canceled := false
			e, end := start(t, s, func(ctx context.Context, _ task.Execution, _ []byte, _ func(context.Context, task.Progress) error) task.Completion {
				select {
				case <-time.After(180 * time.Millisecond):
				case <-ctx.Done():
					canceled = true
				}
				return task.Completion{Outcome: task.Succeeded}
			})
			defer end()
			time.Sleep(110 * time.Millisecond)
			e.StopClaims(context.Background())
			if len(e.Snapshot().PendingRenewals) != 1 {
				t.Fatal(e.Snapshot())
			}
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			if attempts != 2 || lost != canceled || lost && commits != 0 || !lost && commits != 1 {
				t.Fatal(attempts, canceled, commits)
			}
		})
	}
}

type buffered struct {
	source
	closed atomic.Int32
}

func (s *buffered) SetPrefetch(_ context.Context, p task.PrefetchLimit) ([]task.ClaimResult, error) {
	if p.Limit == 0 && s.closed.Add(1) == 1 {
		return nil, errors.New("close pending")
	}
	return nil, nil
}

func TestPrefetchAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &buffered{}
		e, end := start(t, s, nil)
		defer end()
		c := command()
		c.Version++
		c.Permit.MaxPrefetch = 1
		c.Permit.ExpiresAt = time.Now().Add(50 * time.Millisecond)
		e.Apply(context.Background(), c)
		time.Sleep(100 * time.Millisecond)
		if !e.Snapshot().ClaimsStopped || s.closed.Load() != 2 {
			t.Fatal("prefetch not closed", e.Snapshot(), s.closed.Load())
		}
	})
}

type revoking struct {
	source
	events chan task.Revocation
}

func (s *revoking) Watch(context.Context, protocol.Session) (<-chan task.Revocation, error) {
	return s.events, nil
}
func (s *revoking) CheckOwnership(context.Context, task.Execution) (task.Ownership, error) {
	return task.Held, nil
}

func TestCancelAndRevocation(t *testing.T) {
	for _, reason := range []task.Ownership{task.Revoked, task.CancelRequested} {
		synctest.Test(t, func(t *testing.T) {
			s := &revoking{events: make(chan task.Revocation)}
			s.claim = once(result)
			var committed task.Outcome
			s.commit = func(c task.Completion) task.Decision { committed = c.Outcome; return task.Applied }
			id := make(chan task.ExecutionID, 1)
			_, end := start(t, s, func(ctx context.Context, x task.Execution, _ []byte, _ func(context.Context, task.Progress) error) task.Completion {
				id <- x.ID
				<-ctx.Done()
				return task.Completion{Outcome: task.Succeeded}
			})
			defer end()
			s.events <- task.Revocation{Execution: <-id, Reason: reason}
			synctest.Wait()
			if reason == task.Revoked && committed != "" || reason == task.CancelRequested && committed != task.Canceled {
				t.Fatal(committed)
			}
		})
	}
}
