package execution

import (
	"context"
	"sync"
	"time"

	"github.com/hwwadmin/yomi-spot/task"
)

type reportFunc = func(context.Context, task.Progress) error

// 只合并可丢弃的进度。首条与阶段切换同步报告，定时发送使用任务上下文。
// 返回前停止计时并等在途报告结束，绝不越过提交或释放。
func coalesceProgress(ctx context.Context, interval time.Duration, send reportFunc) (reportFunc, func()) {
	if interval <= 0 || send == nil {
		return send, func() {}
	}
	var mu sync.Mutex
	var last task.Progress
	var due time.Time
	var timer *time.Timer
	var stopped bool
	clear := func() {
		if timer != nil {
			timer.Stop()
			timer = nil
		}
	}
	return func(call context.Context, p task.Progress) error {
		mu.Lock()
		defer mu.Unlock()
		if err := call.Err(); err != nil {
			return err
		}
		if stopped || ctx.Err() != nil {
			return context.Canceled
		}
		immediate := p.Stage != last.Stage || !time.Now().Before(due)
		last = p
		if immediate {
			clear()
			due = time.Now().Add(interval)
			return send(call, p)
		}
		if timer == nil {
			var scheduled *time.Timer
			scheduled = time.AfterFunc(time.Until(due), func() {
				mu.Lock()
				defer mu.Unlock()
				if timer != scheduled || stopped || ctx.Err() != nil {
					return
				}
				timer = nil
				due = time.Now().Add(interval)
				_ = send(ctx, last)
			})
			timer = scheduled
		}
		return nil
	}, func() { mu.Lock(); defer mu.Unlock(); stopped = true; clear() }
}
