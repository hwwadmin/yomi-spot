package txqueue

import (
	"context"
	"time"
)

type traceKey struct{}
type Stats struct {
	Wait, Begin, Bind, Read, Decide, Load, Write, Commit time.Duration
	Conflicts                                            int
	Parallel                                             bool
	Protected                                            int    // 竞价并行领取跳过的常驻队首上界。
	Revoked                                              bool   // 已撤销会话只查证或封存拒绝。
	Fallback                                             string // 整池重算原因，不含任务、会话或业务参数。
}

func WithStats(ctx context.Context, s *Stats) context.Context {
	return context.WithValue(ctx, traceKey{}, s)
}
func Trace(ctx context.Context) *Stats {
	if s, _ := ctx.Value(traceKey{}).(*Stats); s != nil {
		return s
	}
	return &Stats{}
}
