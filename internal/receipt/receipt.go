// Package receipt 在一次本地提交或查证期间传递已确认的尝试结果。
// 外部任务源可以只返回 Decision，执行器不会以处理器结果推测最终状态。
package receipt

import (
	"context"

	"github.com/hwwadmin/yomi-spot/task"
)

type key struct{}
type result struct {
	id      task.ExecutionID
	outcome chan task.Outcome
}

func Capture(ctx context.Context, id task.ExecutionID) (context.Context, <-chan task.Outcome) {
	ch := make(chan task.Outcome, 1)
	return context.WithValue(ctx, key{}, result{id, ch}), ch
}

func Confirm(ctx context.Context, id task.ExecutionID, out task.Outcome) {
	if r, ok := ctx.Value(key{}).(result); ok && r.id == id {
		select {
		case r.outcome <- out:
		default:
		}
	}
}
