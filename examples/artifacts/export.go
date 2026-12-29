// Package artifacts 演示可中断的分批导出。业务表只引用最终获准提交的尝试目录。
package artifacts

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hwwadmin/yomi-spot/examples/artifacts/contract"
	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type Result = contract.Result

var Export = contract.Export

// Handler 生成数据和汇总两个文件。需开启 NeedsWorkDir，WorkRoot 与发布目录位于同一文件系统。
func Handler(outputRoot string) worker.Handler[int, Result] {
	return func(ctx context.Context, count int) (Result, error) {
		x, ok := worker.ExecutionFrom(ctx)
		if !ok || count <= 0 || outputRoot == "" {
			return Result{}, errors.New("invalid export")
		}
		if x.WorkDir == "" {
			return Result{}, errors.New("work directory required")
		}
		stage := filepath.Join(x.WorkDir, "files")
		if err := os.Mkdir(stage, 0700); err != nil {
			return Result{}, err
		}
		file, err := os.Create(filepath.Join(stage, "data.csv"))
		if err != nil {
			return Result{}, err
		}
		defer file.Close()
		for i := 0; i < count; i++ {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
			if _, err := fmt.Fprintf(file, "%d,%d\n", i, i*i); err != nil {
				return Result{}, err
			}
			if (i+1)%1000 == 0 || i+1 == count {
				x.TryReport(ctx, task.Progress{Stage: "export", Completed: int64(i + 1), Total: int64(count), Unit: "rows"})
			}
		}
		if err := file.Close(); err != nil {
			return Result{}, err
		}
		if err := os.WriteFile(filepath.Join(stage, "summary.txt"), []byte(fmt.Sprintf("rows=%d\n", count)), 0600); err != nil {
			return Result{}, err
		}
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		// 输出目录不使用外部传入的任务编号。只有 Finish 成功才对业务可见。
		name := protocol.NewID()
		if err := os.Rename(stage, filepath.Join(outputRoot, name)); err != nil {
			return Result{}, err
		}
		return Result{Directory: name, Rows: count}, nil
	}
}
