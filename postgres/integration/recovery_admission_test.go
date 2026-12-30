package integration

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 控制权换代后旧任务仍在执行。阻塞整池控制行的写入，允许并行通道 FOR SHARE。
// 新授权加旧占用恰好能放下时，新领取应通过，旧领取只能重放或拒绝。
func TestRecoveryAdmissionWithOldExecution(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int
	}{
		{"covered", 3}, {"shortfall", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setup(t, true)
			f.table = f.table.WithParallelClaims()
			f.scheduler()
			for i := 1; i <= 6; i++ {
				f.submit(i)
			}
			old := f.allocation(1, 1, f.session("lost-session", protocol.Spot), f.session("unused", protocol.Spot))
			f.install(old)
			src := f.source(f.b2, nil)
			original := request(old.Grants[0])
			held, err := src.Claim(f.ctx, original)
			check(t, err)
			if held.Execution == nil {
				t.Fatal(held)
			}
			a := f.allocation(1, 1, f.session("new-a", protocol.Spot), f.session("new-b", protocol.Spot))
			a.ID.Epoch++
			a.SpotQuota = tc.budget
			a.RouteQuotas = []protocol.RouteUsage{{Route: route, Slots: tc.budget}}
			for i := range a.Grants {
				a.Grants[i].Version = a.ID
				a.Grants[i].Allowance.RouteQuotas = []protocol.RouteUsage{{Route: route, Slots: 1}}
			}
			f.install(a)
			var st pgqueue.ClaimStats
			if tc.budget == 3 {
				lock, err := f.b.DB.BeginTx(f.ctx, nil)
				check(t, err)
				defer lock.Rollback()
				var v string
				check(t, lock.QueryRow("SELECT revision::text FROM "+f.b.Schema+".control FOR SHARE").Scan(&v))
				ctx, cancel := context.WithTimeout(f.ctx, time.Second)
				defer cancel()
				r, err := src.Claim(pgqueue.MeasureClaim(ctx, &st), request(a.Grants[0]))
				if err != nil || !st.Parallel || st.Fallback != "" || r.Execution == nil {
					t.Fatalf("new claim blocked by pool row: %v %+v %+v", err, st, r)
				}
				check(t, lock.Rollback())
			} else {
				// 刻意少报旧代占用。实际余额仅够一份新领取。
				r, err := src.Claim(pgqueue.MeasureClaim(f.ctx, &st), request(a.Grants[0]))
				if err != nil || st.Parallel || st.Fallback != "shared_quota" || r.Execution == nil {
					t.Fatal(err, st, r)
				}
			}
			r, err := src.Claim(f.ctx, request(a.Grants[1]))
			if err != nil || (r.Execution != nil) != (tc.budget == 3) {
				t.Fatal("pool budget", err, r)
			}
			denied, err := src.Claim(f.ctx, request(old.Grants[0]))
			if err == nil || denied.Execution != nil || denied.Reason != task.GrantInvalid {
				t.Fatal("old grant", err, denied)
			}
			replay, err := src.Claim(f.ctx, original)
			if err != nil || replay.Execution == nil || replay.Execution.ID != held.Execution.ID {
				t.Fatal("old receipt", err, replay)
			}
			x, d, err := src.Renew(f.ctx, task.Renewal{Execution: *held.Execution, RequestID: "still-owned"})
			if err != nil || d != task.Applied {
				t.Fatal("old renewal", err, d)
			}
			d, err = src.Commit(f.ctx, task.Completion{Execution: x, Outcome: task.Succeeded, Output: []byte("1")})
			if err != nil || d != task.Applied {
				t.Fatal("old commit", err, d)
			}
		})
	}
}
