package lifecycle

import (
	"context"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/worker/internal/execution"
)

type gate struct {
	Executor
	snap execution.Snapshot
}

func (g *gate) Apply(context.Context, protocol.Command) error {
	g.snap.ClaimsStopped = false
	return nil
}
func (g *gate) StopClaims(context.Context) error { g.snap.ClaimsStopped = true; return nil }
func (g *gate) Snapshot() execution.Snapshot     { return g.snap }

func TestStaleCommandAndExternalOccupancy(t *testing.T) {
	x := &gate{}
	ctx := context.Background()
	s := State{ID: protocol.Session{ID: "s"}, Mode: protocol.SingleSource, Executor: x}
	c := protocol.Command{Session: s.ID, Version: 2, Intent: protocol.Drain}
	if err := s.Apply(ctx, c); err != nil {
		t.Fatal(err)
	}
	stale := protocol.Command{Session: s.ID, Version: 1, Intent: protocol.Run}
	if s.Apply(ctx, stale) == nil {
		t.Fatal("stale command reopened gate")
	}
	h := s.Heartbeat(ctx, 1, protocol.Offer{}, false)
	if h.Applied.Drained || !h.Applied.ClaimsStopped {
		t.Fatal(h)
	}
	x.snap.Occupied.Unresolved = 1
	if s.Heartbeat(ctx, 2, protocol.Offer{}, true).Applied.Drained {
		t.Fatal("unresolved attempt")
	}
	x.snap.Occupied.Unresolved = 0
	if !s.Heartbeat(ctx, 3, protocol.Offer{}, true).Applied.Drained {
		t.Fatal("not drained")
	}
	c.Version = 3
	c.Intent = protocol.Run
	c.Permit = &protocol.Permit{Mode: protocol.SingleSource, Allowance: protocol.Allowance{ExpiresAt: time.Now().Add(-time.Second)}}
	if err := s.Apply(ctx, c); err != nil || !x.snap.ClaimsStopped {
		t.Fatal("expired permit", err)
	}
}
