package execution

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

type progressSource struct{ source }

func (progressSource) ReportProgress(context.Context, task.Execution, task.Progress) error {
	return nil
}
func TestProgressWhileRenewing(t *testing.T) {
	e := New(t.Context(), progressSource{}, nil, Limits{}, time.Second)
	j := &job{stage: "running", renewal: "pending"}
	e.jobs[""] = j
	report := e.reporter(j)
	if err := report(t.Context(), task.Progress{}); !errors.Is(err, ErrProgressUnavailable) {
		t.Fatal(err)
	}
	j.renewal = ""
	if err := report(t.Context(), task.Progress{}); err != nil {
		t.Fatal(err)
	}
	j.revoked = task.CancelRequested
	if err := report(t.Context(), task.Progress{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestIdleBackoffAndPermitRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		s := source{claim: func(r task.ClaimRequest) task.ClaimResult {
			n++
			return task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied, Reason: task.NoMatchingWork}
		}}
		e := New(t.Context(), s, nil, Limits{Slots: 1, ClaimTimeout: time.Second}, time.Second)
		c := command()
		for i := range 12 {
			c.Version = uint64(i + 1)
			c.Permit.ExpiresAt = time.Now().Add(time.Minute)
			if err := e.Apply(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			e.pull()
			time.Sleep(time.Second)
		}
		if n >= 10 || n < 4 || e.idleDelay != 3*time.Second {
			t.Fatal(n, e.idleDelay)
		}
		c.Version++
		c.Permit.ReservationWindow = 300 * time.Millisecond
		if err := e.Apply(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		e.pull()
		if e.idleDelay > 100*time.Millisecond || n < 5 {
			t.Fatal(e.idleDelay)
		}
		e.Drain()
		c.Version++
		if err := e.Apply(t.Context(), c); err != nil || !e.Snapshot().ClaimsStopped {
			t.Fatal("resumed after shutdown", err)
		}
	})
}

func TestCoalesceProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		got := []int64{}
		report, stop := coalesceProgress(ctx, time.Second, func(_ context.Context, p task.Progress) error { got = append(got, p.Completed); return nil })
		for i, stage := range []string{"a", "a", "b", "b", "b"} {
			if err := report(ctx, task.Progress{Stage: stage, Completed: int64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if len(got) != 3 || got[0] != 0 || got[1] != 2 || got[2] != 4 {
			t.Fatal(got)
		}
		_ = report(ctx, task.Progress{Stage: "b", Completed: 5})
		stop()
		time.Sleep(time.Second)
		if len(got) != 3 || !errors.Is(report(ctx, task.Progress{}), context.Canceled) {
			t.Fatal(got)
		}
	})
}

func TestShortLeaseRenewedBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := leasing{}
		s.claim = once(func(r task.ClaimRequest) task.ClaimResult {
			x := result(r)
			x.Execution.ExpiresAt = time.Now().Add(70 * time.Millisecond)
			return x
		})
		renew, commit := 0, 0
		s.renew = func(r task.Renewal) (task.Execution, task.Decision) {
			renew++
			if r.RequestID == "" {
				t.Error("missing request")
			}
			x := r.Execution
			x.ExpiresAt = time.Now().Add(95 * time.Millisecond)
			x.Token = []byte("renewed")
			return x, task.Applied
		}
		s.commit = func(c task.Completion) task.Decision {
			if string(c.Execution.Token) != "renewed" {
				t.Error("stale lease")
			}
			commit++
			return task.Applied
		}
		_, stop := start(t, s, func(context.Context, task.Execution, []byte, func(context.Context, task.Progress) error) task.Completion {
			return task.Completion{Outcome: task.Succeeded}
		})
		defer stop()
		synctest.Wait()
		if renew != 1 || commit != 1 {
			t.Fatal(renew, commit)
		}
	})
}

func TestRejectedGrantWaitsForHeartbeat(t *testing.T) {
	calls := 0
	var e *Executor
	c := command()
	s := source{claim: func(r task.ClaimRequest) task.ClaimResult {
		calls++
		if calls == 2 {
			c.Version++
			if err := e.Apply(t.Context(), c); err != nil {
				t.Fatal(err)
			}
		}
		return task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied, Reason: task.GrantInvalid}
	}}
	e = New(t.Context(), s, nil, Limits{Slots: 1, ClaimTimeout: time.Second}, time.Second)
	if err := e.Apply(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	e.pull()
	e.pull()
	if calls != 1 || !e.Snapshot().ClaimsStopped {
		t.Fatal(calls, e.Snapshot())
	}
	c.Version++
	if err := e.Apply(t.Context(), c); err != nil {
		t.Fatal(err)
	}
	e.pull()
	if calls != 2 || e.Snapshot().ClaimsStopped {
		t.Fatal("old rejection stopped newer command")
	}
}
