// Package artifacts 演示可中断的分批导出。业务表只引用最终获准提交的尝试目录。
package artifacts

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/task"
	"github.com/hwwadmin/yomi-spot/worker"
)

type Result struct {
	Directory string
	Rows      int
}

var Export = task.Definition[int, Result]{Type: protocol.TaskType{Name: "export", InputVersion: "1", OutputVersion: "1"}}

// Handler 生成数据和汇总两个文件。需开启 NeedsWorkDir，WorkRoot 与发布目录位于同一文件系统。
func Handler(outputRoot string) worker.Handler[int, Result] {
	return func(ctx context.Context, count int) (Result, error) {
		exec, ok := ctx.(worker.ExecutionContext)
		if !ok || count <= 0 || outputRoot == "" {
			return Result{}, errors.New("invalid export")
		}
		x := exec.Execution()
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
			if x.Report != nil && ((i+1)%1000 == 0 || i+1 == count) {
				if err := x.Report(ctx, task.Progress{Completed: int64(i + 1), Total: int64(count), Unit: "rows"}); err != nil {
					if ctx.Err() != nil {
						return Result{}, ctx.Err()
					}
					// 进度是可选观察信息，临时上报失败不影响最终提交。
				}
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
