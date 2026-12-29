package pgqueue

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

func TestRejectInvalidManagementInput(t *testing.T) {
	m := new(TableManager)
	ctx := context.Background()
	tx := new(sql.Tx)
	for _, p := range []PriorState{{FailureCount: -1}, {Outcome: task.Succeeded}, {Outcome: task.Failed, RetryAt: time.Now()}} {
		if m.AdoptTx(ctx, tx, "x", p) == nil {
			t.Fatal(p)
		}
	}
	if m.RestartTx(ctx, tx, "x", 0) == nil || m.RestartTx(ctx, nil, "x", 1) == nil || m.RescheduleTx(ctx, tx, "x", 0, time.Time{}) == nil || m.WaitCanceled(ctx, "", 1) == nil {
		t.Fatal("invalid identity")
	}
	if _, err := m.Running(ctx, -1, 1); err == nil {
		t.Fatal("invalid cursor")
	}
	if _, err := m.InspectMany(ctx, []string{"a", ""}); err == nil {
		t.Fatal("empty task id")
	}
	if items, err := m.InspectMany(ctx, nil); err != nil || len(items) != 0 {
		t.Fatal(items, err)
	}
}
