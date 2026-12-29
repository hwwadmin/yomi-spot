package worker

import (
	"errors"
	"os"
	"path/filepath"
)

func createRoot(root string) error {
	if err := os.MkdirAll(root, 0700); err != nil {
		return errors.New("worker work directory unavailable")
	}
	return nil
}

// 使用当前进程的真实权限验证创建、写入和清理。仅删除本次创建的探测目录。
func probeRoot(root string) string {
	dir, err := os.MkdirTemp(root, ".spot-check-")
	if err != nil {
		return "workdir_unavailable"
	}
	err = os.WriteFile(filepath.Join(dir, "probe"), []byte{0}, 0600)
	if os.RemoveAll(dir) != nil {
		return "workdir_cleanup_failed"
	}
	if err != nil {
		return "workdir_unwritable"
	}
	return ""
}
