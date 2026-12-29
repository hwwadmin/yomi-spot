// Package tasktest 提供任务源可以复用的契约断言。
package tasktest

import (
	"bytes"
	"context"
	"testing"

	"github.com/hwwadmin/yomi-spot/task"
)

// ClaimReplay 同时通过原请求和只查证请求确认同一份执行。
func ClaimReplay(t testing.TB, ctx context.Context, src task.TaskSource, r task.ClaimRequest) task.ClaimResult {
	t.Helper()
	first, err := src.Claim(ctx, r)
	if err != nil || first.Decision != task.Applied || first.Execution == nil || first.Payload == nil {
		t.Fatalf("claim %s: %v (%s)", first.Decision, err, first.Reason)
	}
	for _, req := range []task.ClaimRequest{r, {RequestID: r.RequestID, LookupOnly: true, Authority: task.Authority{Session: r.Session}}} {
		got, err := src.Claim(ctx, req)
		if err != nil || got.Decision != task.Applied || got.Execution == nil || got.Execution.ID != first.Execution.ID || !bytes.Equal(got.Execution.Token, first.Execution.Token) || got.Payload == nil || !bytes.Equal(got.Payload.Input, first.Payload.Input) {
			t.Fatalf("claim replay changed: %v", err)
		}
	}
	return first
}

// CommitReplay 模拟提交回包丢失，查证后重复提交不得重做业务写入。
func CommitReplay(t testing.TB, ctx context.Context, src interface {
	task.TaskSource
	task.Resolver
}, c task.Completion) {
	t.Helper()
	if d, err := src.Commit(ctx, c); err != nil || d != task.Applied {
		t.Fatalf("commit %s: %v", d, err)
	}
	if d, err := src.ResolveCommit(ctx, c.Execution.ID); err != nil || d != task.Applied {
		t.Fatalf("resolve %s: %v", d, err)
	}
	if d, err := src.Commit(ctx, c); err != nil || d != task.Applied {
		t.Fatalf("replay %s: %v", d, err)
	}
}
