package pgqueue

import (
	"context"
	"errors"
	"io/fs"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/internal/txqueue"
)

// Preflight 在切换前验证队列迁移和已有表候选全集。使用只读快照，
// 即使启用了 UniqueCandidates 也执行全量校验。不会运行 Load、Finish 或修改授权。
// 使用能读取迁移记录的连接，耗时受 Binding.TransactionTimeout 限制。
func Preflight(ctx context.Context, b Binding, table Table) error {
	q, err := open(ctx, b, &table)
	if err != nil {
		return err
	}
	versions, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	_, err = q.run(ctx, table.Routing.Queue, false, func(ctx context.Context, t *txqueue.Tx) error {
		var ready bool
		err := t.QueryRowContext(ctx, "SELECT NOT EXISTS(SELECT jsonb_array_elements_text($1::jsonb) EXCEPT SELECT version FROM "+t.Schema+".queue_migrations)", txqueue.Key(versions)).Scan(&ready)
		if err != nil {
			return err
		}
		if !ready {
			return errors.New("pgqueue: missing queue migrations")
		}
		_, err = q.read(ctx, t, sampleRows)
		return err
	})
	return err
}
