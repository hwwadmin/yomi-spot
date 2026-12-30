package execution

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

type commitFault struct {
	leasing
	submit  func(context.Context, task.Completion) (task.Decision, error)
	resolve func(task.ExecutionID) task.Decision
}

func (s *commitFault) Commit(ctx context.Context, c task.Completion) (task.Decision, error) {
	return s.submit(ctx, c)
}
func (s *commitFault) ResolveCommit(_ context.Context, id task.ExecutionID) (task.Decision, error) {
	return s.resolve(id), nil
}

func TestCommitRejectionCannotRenewForever(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &commitFault{}
		started := time.Now()
		var renewals int
		s.claim = once(func(r task.ClaimRequest) task.ClaimResult {
			got := result(r)
			got.Execution.ExpiresAt = started.Add(200 * time.Millisecond)
			return got
		})
		s.submit = func(context.Context, task.Completion) (task.Decision, error) {
			return task.NotApplied, nil
		}
		s.renew = func(r task.Renewal) (task.Execution, task.Decision) {
			if time.Since(started) >= time.Second {
				t.Error("renewed beyond original commit budget")
			}
			renewals++
			x := r.Execution
			x.ExpiresAt = time.Now().Add(200 * time.Millisecond)
			return x, task.Applied
		}
		e, stop := start(t, s, func(context.Context, task.Execution, []byte, func(context.Context, task.Progress) error) task.Completion {
			return task.Completion{Outcome: task.Succeeded}
		})
		defer stop()
		synctest.Wait()
		e.StopClaims(t.Context())
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if renewals == 0 || !e.Snapshot().Occupied.Empty() {
			t.Fatal(renewals, e.Snapshot())
		}
	})
}

// 分别注入写回等待、已提交但回执丢失、续租回执丢失和确实失权。
// 虚拟时钟的执行权、提前续租时间和提交超时与多进程场景相同。
func TestCommitLeaseRecovery(t *testing.T) {
	for _, mode := range []string{"retry", "applied", "lost"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &commitFault{}
				started := time.Now()
				var id task.ExecutionID
				var handlers, queries, renewals int
				var commits atomic.Int32
				var request string
				s.claim = once(func(r task.ClaimRequest) task.ClaimResult {
					got := result(r)
					id = got.Execution.ID
					got.Execution.ExpiresAt = started.Add(4 * time.Second)
					got.Execution.Token = []byte("initial")
					return got
				})
				s.submit = func(ctx context.Context, c task.Completion) (task.Decision, error) {
					attempt := commits.Add(1)
					if c.Execution.ID != id || c.Outcome != task.Succeeded || string(c.Output) != "answer" {
						t.Error("commit changed", c)
					}
					if attempt == 1 {
						<-ctx.Done()
						if elapsed := time.Since(started); elapsed != 2*time.Second {
							t.Error("no time reserved for resolution", elapsed)
						}
						return task.Unknown, ctx.Err()
					}
					if queries != 2 || renewals != 2 || string(c.Execution.Token) != "new" || !c.Execution.ExpiresAt.After(started.Add(4*time.Second)) {
						t.Error("retry without proof and new credentials", queries, renewals, c.Execution)
					}
					return task.Applied, nil
				}
				s.resolve = func(key task.ExecutionID) task.Decision {
					if key != id || renewals != 0 {
						t.Error("verified wrong attempt or renewed before resolving")
					}
					queries++
					if queries == 1 {
						return task.Unknown
					}
					if mode == "applied" {
						return task.Applied
					}
					return task.NotApplied
				}
				s.renew = func(r task.Renewal) (task.Execution, task.Decision) {
					renewals++
					if commits.Load() != 1 || queries != 2 || r.Execution.ID != id || string(r.Execution.Token) != "initial" || r.RequestID == "" {
						t.Error("premature or invalid renewal", r)
					}
					if renewals == 1 {
						request = r.RequestID
						return task.Execution{}, task.Unknown
					}
					if r.RequestID != request {
						t.Error("new ID after ambiguous renewal")
					}
					if mode == "lost" {
						return task.Execution{}, task.Lost
					}
					x := r.Execution
					x.Token = []byte("new")
					x.ExpiresAt = time.Now().Add(4 * time.Second)
					return x, task.Applied
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				e := New(ctx, s, func(context.Context, task.Execution, []byte, func(context.Context, task.Progress) error) task.Completion {
					handlers++
					return task.Completion{Outcome: task.Succeeded, Output: []byte("answer")}
				}, Limits{Slots: 1, MaxPrefetch: 1, ClaimTimeout: time.Second, CommitTimeout: 5 * time.Second}, 2*time.Second)
				c := command()
				if err := e.Apply(ctx, c); err != nil {
					t.Fatal(err)
				}
				done := make(chan struct{})
				go func() { defer close(done); e.Run(c.Session) }()
				synctest.Wait()
				e.StopClaims(ctx)
				time.Sleep(2050 * time.Millisecond)
				synctest.Wait()
				if mode != "applied" && (len(e.Snapshot().PendingRenewals) != 1 || commits.Load() != 1) {
					t.Error("unresolved renewal did not retain execution", e.Snapshot())
				}
				time.Sleep(300 * time.Millisecond)
				synctest.Wait()
				if !e.Snapshot().Occupied.Empty() || handlers != 1 || queries != 2 {
					t.Error("incomplete or repeated handler", e.Snapshot(), handlers, queries)
				}
				if n := commits.Load(); mode == "retry" && n != 2 || mode != "retry" && n != 1 || mode == "applied" && renewals != 0 || mode != "applied" && renewals != 2 {
					t.Error("unexpected side effects", n, renewals)
				}
				cancel()
				<-done
			})
		})
	}
}
