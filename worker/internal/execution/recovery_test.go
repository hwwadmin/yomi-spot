package execution

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

// 注入整批新许可、等待中换版和停领。延迟期间不能持有领取占位，醒来只用最新许可。
func TestRecoveryFirstClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := command()
		c.Session.Worker.Source = protocol.Spot
		var calls []task.ClaimRequest
		src := source{claim: func(r task.ClaimRequest) task.ClaimResult {
			calls = append(calls, r)
			return task.ClaimResult{RequestID: r.RequestID, Decision: task.NotApplied}
		}}
		newExec := func(rejoin bool) *Executor {
			e := New(t.Context(), src, nil, Limits{Slots: 1, ClaimTimeout: 5 * time.Second}, time.Second)
			e.SpreadFirstClaim = rejoin
			if err := e.Apply(t.Context(), c); err != nil {
				t.Fatal(err)
			}
			e.pull()
			return e
		}
		newExec(false)
		if len(calls) != 1 {
			t.Fatal("cold claim delayed")
		}
		active, stopped, draining := newExec(true), newExec(true), newExec(true)
		if len(calls) != 1 || !active.Snapshot().Occupied.Empty() {
			t.Fatal("recovery reserved a slot")
		}
		delay := time.Until(active.next)
		if delay <= 0 || delay > 2*time.Second {
			t.Fatal(delay)
		}
		c.Version++
		c.Permit.ExpiresAt = c.Permit.ExpiresAt.Add(time.Minute)
		if err := active.Apply(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		stopped.StopClaims(t.Context())
		draining.Drain()
		time.Sleep(delay - time.Nanosecond)
		active.pull()
		if len(calls) != 1 {
			t.Fatal("refresh collapsed spread")
		}
		time.Sleep(time.Nanosecond)
		active.pull()
		stopped.pull()
		draining.pull()
		if len(calls) != 2 || calls[1].CommandVersion != c.Version {
			t.Fatal("stale or stopped claim", calls)
		}
		time.Sleep(40 * time.Millisecond)
		active.pull()
		if len(calls) != 3 {
			t.Fatal("spread applied to ordinary polling")
		}
	})
}

func TestRecoveryExpiredPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := command()
		c.Permit.ExpiresAt = time.Now().Add(100 * time.Millisecond)
		e := New(t.Context(), source{claim: func(r task.ClaimRequest) task.ClaimResult {
			t.Fatal("expired command reached source")
			return task.ClaimResult{}
		}}, nil, Limits{Slots: 1, ClaimTimeout: time.Second}, time.Second)
		e.SpreadFirstClaim = true
		if err := e.Apply(t.Context(), c); err != nil {
			t.Fatal(err)
		}
		e.pull()
		time.Sleep(100 * time.Millisecond)
		e.pull()
		if s := e.Snapshot(); !s.ClaimsStopped || !s.Occupied.Empty() {
			t.Fatal(s)
		}
	})
}

func TestRecoverySpreadBounds(t *testing.T) {
	bins := map[time.Duration]bool{}
	for i := range 500 {
		id := fmt.Sprintf("restart-%04d-%d", i, 37*i)
		d := recoveryDelay(id, 5*time.Second, time.Minute)
		if d < 0 || d >= 2*time.Second || d != recoveryDelay(id, 5*time.Second, time.Minute) {
			t.Fatal(d)
		}
		bins[d/(100*time.Millisecond)] = true
		if recoveryDelay(id, time.Second, time.Minute) >= 500*time.Millisecond || recoveryDelay(id, time.Minute, time.Second) >= 250*time.Millisecond || recoveryDelay(id, time.Second, 0) != 0 {
			t.Fatal("delay exceeds budget")
		}
	}
	if len(bins) < 15 {
		t.Fatal("recovery requests concentrated", bins)
	}
}
