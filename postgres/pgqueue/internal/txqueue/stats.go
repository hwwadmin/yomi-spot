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
