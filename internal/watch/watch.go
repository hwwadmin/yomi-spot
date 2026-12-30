// Package watch 将 SDK 自己的撤销订阅纳入执行器的生命周期。
// 自定义来源可能返回共享的长寿命通道，不能把通道关闭当作停机条件。
package watch

import (
	"context"
	"sync"
)

type groupKey struct{}

func WithGroup(ctx context.Context, group *sync.WaitGroup) context.Context {
	return context.WithValue(ctx, groupKey{}, group)
}

// Go 在 Watch 返回前登记。直接调用任务源时仍由调用方取消上下文、等待通道关闭。
func Go(ctx context.Context, run func()) {
	if group, ok := ctx.Value(groupKey{}).(*sync.WaitGroup); ok {
		group.Go(run)
		return
	}
	go run()
}
