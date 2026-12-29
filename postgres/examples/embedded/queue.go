// Package embedded 装配示例 Worker。
package embedded

import (
	"context"

	"github.com/hwwadmin/yomi-spot/examples/artifacts/contract"
	"github.com/hwwadmin/yomi-spot/postgres/examples/embedded/mapping"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
)

// Queue 与控制端复用同一映射。
func Queue(ctx context.Context, b pgqueue.Binding) (pgqueue.Table, pgqueue.Mapping[int, contract.Result], error) {
	return mapping.Queue(ctx, b)
}
