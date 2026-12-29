package pgqueue

import (
	"math"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
)

func TestClaimPrefixBound(t *testing.T) {
	now := time.Now()
	tx := &txqueue.Tx{At: now}
	add := func(kind protocol.Source, n int, expiry time.Time) {
		tx.Allocation.Grants = append(tx.Allocation.Grants, task.Grant{
			Session:   protocol.Session{Worker: protocol.WorkerID{Source: kind}},
			Allowance: protocol.Allowance{Quota: n, ExpiresAt: expiry},
		})
	}
	add(protocol.Spot, 100, now.Add(time.Hour))
	add(protocol.Resident, 100, now)
	if n, ok := claimPrefix(tx); n != 1 || !ok {
		t.Fatal(n, ok)
	}
	add(protocol.Resident, 2, now.Add(time.Hour))
	add(protocol.Resident, 3, now.Add(time.Hour))
	if n, ok := claimPrefix(tx); n != 6 || !ok {
		t.Fatal(n, ok)
	}
	next := tx.Allocation.Clone()
	next.Grants[2].Allowance.Quota = 10
	if got, ok := claimPrefix(tx, next); !ok || got != 14 {
		t.Fatal("larger new allocation", got)
	}
	if got, ok := claimPrefix(tx, task.Allocation{}); !ok || got != 6 {
		t.Fatal("larger old allocation", got)
	}
	add(protocol.Resident, 4090, now.Add(time.Hour))
	if n, ok := claimPrefix(tx); n != 4096 || !ok {
		t.Fatal(n, ok)
	}
	for _, n := range []int{4091, math.MaxInt, -1} {
		tx.Allocation.Grants[4].Allowance.Quota = n
		if _, ok := claimPrefix(tx); ok {
			t.Fatal("invalid bound", n)
		}
	}
}
