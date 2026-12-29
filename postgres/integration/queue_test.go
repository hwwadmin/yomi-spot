package integration

import (
	"testing"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/task/tasktest"
)

func TestClaimReplay(t *testing.T) {
	both(t, func(f *fixture) {
		t, ctx := f.t, f.ctx
		f.submit(3)
		a := f.allocation(1, 1, f.session("r", protocol.Resident), f.session("s", protocol.Spot))
		f.install(a)
		s := f.source(f.b2, nil)
		got, err := s.Claim(ctx, request(a.Grants[1]))
		check(t, err)
		if got.Decision != task.NotApplied || got.Reason != task.ResidentReserved {
			t.Fatal(got)
		}
		r := request(a.Grants[0])
		first := tasktest.ClaimReplay(t, ctx, s, r)
		if string(first.Payload.Input) != "3" {
			t.Fatal("wrong input")
		}
		f.install(f.allocation(2, 1))
		checkAgain, err := s.Claim(ctx, r)
		check(t, err)
		if checkAgain.Execution == nil || checkAgain.Execution.ID != first.Execution.ID {
			t.Fatal("replay after withdrawal")
		}
		c := task.Completion{Execution: *first.Execution, Outcome: task.Succeeded, Output: []byte("9")}
		tasktest.CommitReplay(t, ctx, s, c)
		c.Output = []byte("8")
		if d, err := s.Commit(ctx, c); err == nil || d == task.Applied {
			t.Fatal("conflicting replay")
		}
		f.assertResult(3, 1, 0)
	})
}
