package embedded

import (
	"context"
	"net/http"
	"time"

	"github.com/hwwadmin/yomi-spot/controlhttp"
	"github.com/hwwadmin/yomi-spot/examples/artifacts"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue/tableworker"
	"github.com/hwwadmin/yomi-spot/worker"
)

// RunWorker 由业务程序启动。常驻传入 ResidentID，竞价传入 Guest 和对应的构建信息。
// workRoot 与输出目录须在同一文件系统，输出目录要对结果使用方可见。
func RunWorker(ctx context.Context, b pgqueue.Binding, cfg worker.Config, guest worker.Guest, endpoint string, client *http.Client, output string) error {
	bindings, err := WorkerBindings(ctx, b, cfg, guest, endpoint, client, output)
	if err != nil {
		return err
	}
	// 示例给在途任务 30 秒，实际值由宿主依据任务和进程退出期限设置。
	return worker.RunManaged(ctx, bindings, 30*time.Second)
}

// WorkerBindings 供需要保留 Worker 并主动 Shutdown 的宿主使用。
func WorkerBindings(ctx context.Context, b pgqueue.Binding, cfg worker.Config, guest worker.Guest, endpoint string, client *http.Client, output string) (worker.Bindings, error) {
	table, mapping, err := Queue(ctx, b)
	if err != nil {
		return worker.Bindings{}, err
	}
	control, err := controlhttp.NewClient(endpoint, client)
	if err != nil {
		return worker.Bindings{}, err
	}
	return tableworker.BindWorker(ctx, worker.Bindings{Config: cfg, Control: control, Guest: guest}, b, table, mapping, artifacts.Handler(output), tableworker.Options{NeedsWorkDir: true})
}
