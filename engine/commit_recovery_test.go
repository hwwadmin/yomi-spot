package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/internal/testkit"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

// 提交后既丢回包又无法查证。阻止新代接管，单独观察旧代是否还能发许可。
type uncertainState struct {
	testkit.Store
	foreign           bool
	lost, recoverable atomic.Bool
}

func (s *uncertainState) Commit(ctx context.Context, c state.Change) (uint64, error) {
	rev, err := s.Store.Commit(ctx, c)
	if err == nil && c.Pause != nil && s.lost.CompareAndSwap(false, true) {
		return 0, errors.New("lost commit reply")
	}
	return rev, err
}

func (s *uncertainState) Read(ctx context.Context, p protocol.Pool) (state.Snapshot, error) {
	snap, err := s.Store.Read(ctx, p)
	if s.lost.Load() && !s.recoverable.Load() {
		if !s.foreign {
			return state.Snapshot{}, errors.New("read unavailable")
		}
		snap.LastCommitID = "different-change"
	}
	return snap, err
}

func (s *uncertainState) Acquire(ctx context.Context, p protocol.Pool, holder string, ttl time.Duration) (state.Lease, error) {
	if s.lost.Load() && !s.recoverable.Load() {
		return state.Lease{}, errors.New("no takeover yet")
	}
	return s.Store.Acquire(ctx, p, holder, ttl)
}

func TestUnresolvedStateCommitFencesOldEpoch(t *testing.T) {
	for _, mode := range []string{"read_failure", "foreign_receipt"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				s := &uncertainState{foreign: mode == "foreign_receipt"}
				e, err := engine.Start(ctx, engine.Config{ControllerID: "control"}, engine.Dependencies{Store: s}, config(), engine.PoolDependencies{})
				if err != nil {
					t.Fatal(err)
				}
				defer e.Close()
				who := engine.Identity{Principal: "alice"}
				r := protocol.Registration{Pool: key, Source: protocol.Resident, ResidentID: "worker", BootID: "first", Versions: protocol.Versions{Min: 1, Max: 1},
					Offer: protocol.Offer{Slots: 1, Types: []protocol.TaskType{job}}, HeartbeatInterval: time.Second}
				reg, err := e.Register(ctx, who, r)
				if err != nil {
					t.Fatal(err)
				}
				h := protocol.Heartbeat{Session: reg.Session, Phase: protocol.Ready, Offer: r.Offer, Sequence: 1, Applied: protocol.Acknowledgement{Version: reg.Command.Version}}
				if _, err = e.Heartbeat(ctx, who, h); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Second)
				h.Sequence++
				cmd, err := e.Heartbeat(ctx, who, h)
				if err != nil || cmd.Permit == nil {
					t.Fatal("missing initial permit", err)
				}
				if err = e.SetMaintenance(ctx, key, true); err == nil || !s.lost.Load() {
					t.Fatal("unverified commit accepted")
				}
				for range 4 {
					h.Sequence++
					if cmd, err = e.Heartbeat(ctx, who, h); err == nil || cmd.Permit != nil {
						t.Fatal("stale permit after uncertain commit", err)
					}
					time.Sleep(5 * time.Second)
				}
				if _, err = e.Register(ctx, who, r); err == nil {
					t.Fatal("registered under stale snapshot")
				}
				if err = e.SetMaintenance(ctx, key, false); err == nil {
					t.Fatal("changed stale snapshot")
				}
				s.recoverable.Store(true)
				time.Sleep(6 * time.Second)
				v, err := e.Inspect(ctx, key)
				if err != nil || !v.ClaimsPaused || !v.ScalingPaused {
					t.Fatal("did not recover persisted pause", err, v)
				}
				h.Sequence++
				if _, err = e.Heartbeat(ctx, who, h); !errors.Is(err, protocol.ErrRegisterRequired) {
					t.Fatal("old session survived takeover", err)
				}
				r.BootID = "second"
				again, err := e.Register(ctx, who, r)
				if err != nil || again.Command.Intent != protocol.Pause || again.Command.Permit != nil {
					t.Fatal("new session ignored pause", err)
				}
			})
		})
	}
}
