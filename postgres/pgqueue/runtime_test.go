package pgqueue

import (
	"errors"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

func TestRuntimeStatusPrecedence(t *testing.T) {
	now := time.Now()
	s := TableStatus{RetryAt: now.Add(time.Second)}
	if s.runtimeStatus(false, now) != "backoff" || s.runtimeStatus(false, s.RetryAt) != "pending" || s.runtimeStatus(true, now) != "reclaim_pending" {
		t.Fatal(s)
	}
	s.Active = &AttemptInfo{}
	if s.runtimeStatus(true, now) != "running" {
		t.Fatal(s)
	}
	s.CancelRequested = true
	if s.runtimeStatus(true, now) != "cancel_pending" {
		t.Fatal(s)
	}
	s.Outcome = task.Canceled
	if s.runtimeStatus(false, now) != "canceled" {
		t.Fatal(s)
	}
	c := &ManagementConflict{2, "active"}
	if !errors.Is(c, ErrConflict) || c.Error() == "" {
		t.Fatal(c)
	}
}
