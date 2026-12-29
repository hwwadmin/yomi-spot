package engine

import (
	"slices"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/provider"
	"github.com/hwwadmin/yomi-spot/state"
)

func TestExplicitRetrySchedule(t *testing.T) {
	delays := []time.Duration{time.Second, 4 * time.Second, 8 * time.Second}
	r := RetryPolicy{Delays: delays}
	if normalizeRetry(&r) != nil || r.MaxAttempts != 4 || !slices.Equal(retryDelays(r), delays) {
		t.Fatal(r)
	}
	delays[0] = 0
	if retryDelays(r)[0] != time.Second {
		t.Fatal("borrowed caller slice")
	}
	for _, bad := range []RetryPolicy{{Delays: delays}, {Delays: r.Delays, InitialBackoff: time.Second}, {MaxAttempts: 2, Delays: r.Delays}} {
		if normalizeRetry(&bad) == nil {
			t.Fatal(bad)
		}
	}
}

func TestPauseProbeAndCommandDeadlines(t *testing.T) {
	now := time.Now()
	m := &member{intent: protocol.Run}
	m.ID.Worker.Source = protocol.Resident
	m.Issued = protocol.Command{Version: 2, Intent: protocol.Run}
	m.Latest = &protocol.Heartbeat{Applied: protocol.Acknowledgement{Version: 1}, Phase: protocol.Ready}
	m.ReceivedAt = now
	p := pool{members: map[protocol.WorkerID]*member{m.ID.Worker: m}, policy: Timing{HeartbeatTimeout: time.Minute, CommandTimeout: time.Second}}
	p.config.Claims.ResidentCheckInterval = time.Second
	p.reviewCommands(now)
	p.reviewCommands(now.Add(time.Second))
	if m.intent != protocol.Pause || m.timeoutReason != "command_timeout" {
		t.Fatal(m)
	}
	m.Issued = protocol.Command{Version: 3, Intent: protocol.Pause}
	p.reviewCommands(now.Add(2 * time.Second))
	if m.intent != protocol.Pause {
		t.Fatal("resumed before acknowledgement")
	}
	m.Latest.Phase = protocol.Paused
	m.Latest.Applied = protocol.Acknowledgement{Version: 3, ClaimsStopped: true}
	p.reviewCommands(now.Add(3 * time.Second))
	if m.intent != protocol.Run || m.timeoutReason != "" {
		t.Fatal(m)
	}
	m.intent = protocol.Pause
	p.reviewCommands(now.Add(4 * time.Second))
	if m.intent != protocol.Pause {
		t.Fatal("manual pause cleared")
	}
	m.ID.Worker.Source = protocol.Spot
	p.config.Spot = &SpotConfig{Scaling: ScalingPolicy{Windows: ScalingWindows{DrainTimeout: time.Second}}}
	m.intent, m.draining, m.Issued.Intent = protocol.Run, true, protocol.Drain
	m.Latest.Occupied.Executing = 1
	p.reviewCommands(now.Add(5 * time.Second))
	p.reviewCommands(now.Add(6 * time.Second))
	if m.timeoutReason != "drain_timeout" || m.Issued.Intent != protocol.Drain {
		t.Fatal("timeout stopped active work")
	}
}

func TestTerminationRetryLimit(t *testing.T) {
	if terminationBlocked(state.Operation{Status: provider.Uncertain, Attempts: 1}) || !terminationBlocked(state.Operation{Attempts: maxTerminationAttempts}) || !terminationBlocked(state.Operation{Status: provider.Rejected, Failure: provider.AccessDenied}) {
		t.Fatal("unsafe termination policy")
	}
}

func TestUnavailableObserverDoesNotBlock(t *testing.T) {
	p := pool{events: make(chan Event)}
	done := make(chan struct{})
	go func() { p.emit(Event{Code: "test"}); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("observer blocked controller")
	}
}

func TestRetryBudgetRepeatsLastDelay(t *testing.T) {
	r := RetryPolicy{Delays: []time.Duration{time.Second, time.Minute}, MaxAttempts: 5}
	if normalizeRetry(&r) != nil || !slices.Equal(retryDelays(r), []time.Duration{time.Second, time.Minute, time.Minute, time.Minute}) {
		t.Fatal(r)
	}
	if len(r.Delays) != 2 {
		t.Fatal("modified explicit schedule")
	}
}
