package pgqueue

import (
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestFailureDecisions(t *testing.T) {
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name     string
		j        txqueue.Job
		c        task.Completion
		outcome  task.Outcome
		cause    task.FailureCause
		failures int
	}{
		{"canceled", txqueue.Job{Cancel: true}, task.Completion{Outcome: task.Retryable}, task.Canceled, "", 0},
		{"bad input", txqueue.Job{}, task.Completion{Cause: task.InvalidInput, Outcome: task.Failed}, task.Failed, task.InvalidInput, 0},
		{"output limit", txqueue.Job{MaxOutputBytes: 1}, task.Completion{Outcome: task.Succeeded, Output: []byte("42")}, task.Failed, task.InvalidOutput, 0},
		{"deadline", txqueue.Job{Deadline: now.Add(time.Second)}, task.Completion{Outcome: task.Retryable}, task.Failed, task.DeadlineExceeded, 1},
		{"retry", txqueue.Job{}, task.Completion{Outcome: task.Retryable}, task.Retryable, "", 1},
		{"permanent", txqueue.Job{}, task.Completion{Outcome: task.Failed}, task.Failed, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := tc.j
			j.RetryDelays = []time.Duration{time.Second}
			r := decideResult(j, tc.c, now)
			if r.FailureCount != tc.failures || r.Outcome != tc.outcome || r.Cause != tc.cause || len(r.Output) > 0 || r.RetryAt.IsZero() == (tc.outcome == task.Retryable) {
				t.Fatal(r)
			}
			if err := applyWrite(&j, r, Superseded, now); err != nil || j.Terminal != nil || j.FailureCount != 0 {
				t.Fatal("stale result changed job")
			}
			if err := applyWrite(&j, r, "", now); err == nil {
				t.Fatal("unknown write decision accepted")
			}
		})
	}
}

func TestRejectedWriteDoesNotConsumeBudget(t *testing.T) {
	for decision, terminal := range map[WriteResult]task.Outcome{Superseded: "", RowCanceled: task.Canceled, AlreadyDone: task.Succeeded} {
		var j txqueue.Job
		j.FailureCount = 2
		r := TableResult[[]byte]{Outcome: task.Retryable, FailureCount: 3, RetryAt: time.Now().Add(time.Hour)}
		if err := applyWrite(&j, r, decision, time.Now()); err != nil {
			t.Fatal(err)
		}
		if j.FailureCount != 2 || !j.RetryAt.IsZero() || (j.Terminal != nil) != (terminal != "") || j.Terminal != nil && j.Terminal.Outcome != terminal {
			t.Fatal(decision, j)
		}
	}
}

func TestCandidateTimeAndRouting(t *testing.T) {
	now := time.Unix(100, 0)
	var v view
	v.purpose = expireRows
	v.consider(txqueue.Job{Deadline: now.Add(time.Second), ReadyAt: now.Add(time.Second)}, false, now)
	v.consider(txqueue.Job{ActiveID: "active", Deadline: now}, true, now)
	v.purpose = claimRows
	v.consider(txqueue.Job{ReadyAt: now}, true, now)
	v.consider(txqueue.Job{}, false, now)
	if len(v.ready) != 1 || len(v.expired) != 1 {
		t.Fatal("eligibility")
	}
	q := protocol.QueueRef{Scope: "s", Pool: protocol.Pool{Namespace: "test", Name: "cpu"}}
	r := protocol.Route{Queue: "q", Type: protocol.TaskType{Name: "n", InputVersion: "i", OutputVersion: "o"}}
	if _, err := routesFor(task.Routing{Queue: q, Routes: []protocol.Route{r, r}}, q.Scope); err == nil {
		t.Fatal("ambiguous routing")
	}
	if _, err := BindFinalizer(Mapping[int, int]{}); err == nil {
		t.Fatal("empty finalizer")
	}
}
