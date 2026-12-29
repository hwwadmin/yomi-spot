package lifecycle

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
)

// State 只由心跳循环推进。指令失效只关闭领取，执行权由任务源单独裁决。
type State struct {
	ID         protocol.Session
	Mode       protocol.ClaimMode
	Command    protocol.Command
	Healthy    bool
	ReasonCode string
	Check      func(context.Context) bool
	Executor   Executor
}

func (s *State) Apply(ctx context.Context, c protocol.Command) error {
	if c.Session != s.ID || c.Version == 0 || c.Version < s.Command.Version {
		return errors.New("stale worker command")
	}
	if c.Version == s.Command.Version && !reflect.DeepEqual(c, s.Command) {
		return errors.New("conflicting worker command")
	}
	if c.Intent != protocol.Run && c.Intent != protocol.Pause && c.Intent != protocol.Drain && c.Intent != protocol.Stop {
		return errors.New("unknown worker intent")
	}
	if c.Permit != nil && (c.Intent != protocol.Run || c.Permit.Mode != s.Mode || c.Permit.Quota < 0 || c.Permit.Quota > c.Permit.Capacity.Slots ||
		s.Mode == protocol.AtomicReservation && (c.Permit.GrantVersion.Epoch == 0 || c.Permit.GrantVersion.Revision == 0)) {
		return errors.New("invalid permit")
	}
	s.Command = c.Clone()
	if c.Intent != protocol.Run || c.Permit != nil && !time.Now().Before(c.Permit.ExpiresAt) {
		s.Healthy = false
		return s.Executor.StopClaims(ctx)
	}
	// 运行中亦复查，资源耗尽时只停新领取，已有任务继续续期。
	s.Healthy = s.Check == nil || s.Check(ctx)
	if !s.Healthy || c.Permit == nil || !time.Now().Before(c.Permit.ExpiresAt) {
		return s.Executor.StopClaims(ctx)
	}
	return s.Executor.Apply(ctx, c)
}

func (s *State) Heartbeat(ctx context.Context, seq uint64, offer protocol.Offer, externalIdle bool) protocol.Heartbeat {
	c := s.Command
	if c.Permit != nil && !time.Now().Before(c.Permit.ExpiresAt) {
		s.Healthy = false
		s.Executor.StopClaims(ctx)
	}
	snap := s.Executor.Snapshot()
	ack := protocol.Acknowledgement{Version: c.Version, ClaimsStopped: snap.ClaimsStopped}
	phase := protocol.Checking
	switch c.Intent {
	case protocol.Stop:
		phase = protocol.Stopping
	case protocol.Drain:
		phase = protocol.Draining
		ack.Drained = snap.ClaimsStopped && snap.Occupied.Empty() && externalIdle
		if ack.Drained {
			phase = protocol.Drained
		}
	case protocol.Pause:
		phase = protocol.Paused
	case protocol.Run:
		if s.Healthy && !snap.ResourceBlocked {
			phase = protocol.Ready
		}
	}
	reason := ""
	if phase == protocol.Checking {
		reason = s.ReasonCode
		if snap.ResourceBlocked {
			reason = "resource_blocked"
		}
	}
	return protocol.Heartbeat{ReasonCode: reason, Session: s.ID, Sequence: seq, Offer: offer, Phase: phase, Applied: ack, Occupied: snap.Occupied, Usage: snap.Usage}
}
