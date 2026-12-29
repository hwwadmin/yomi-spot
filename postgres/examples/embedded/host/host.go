// Package host 将报表任务挂到宿主已有的 HTTPS 服务。
package host

import (
	"context"
	"net/http"

	"github.com/hwwadmin/yomi-spot/controlhttp"
	"github.com/hwwadmin/yomi-spot/engine"
	"github.com/hwwadmin/yomi-spot/examples/artifacts/contract"
	"github.com/hwwadmin/yomi-spot/postgres/examples/embedded/mapping"
	"github.com/hwwadmin/yomi-spot/postgres/pghost"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
)

// Start 由宿主传入连接、策略与认证回调。可直接用返回的控制器管理资源池。
func Start(ctx context.Context, cfg pghost.Config, identity func(*http.Request) (engine.Identity, error)) (*engine.Controller, http.Handler, error) {
	table, err := mapping.Table(ctx, cfg.Queue)
	if err != nil {
		return nil, nil, err
	}
	controller, err := pghost.StartMapped(ctx, cfg, table, pgqueue.Mapping[int, contract.Result]{Definition: contract.Export})
	if err != nil {
		return nil, nil, err
	}
	return controller, controlhttp.Handler(controller, identity), nil
}
