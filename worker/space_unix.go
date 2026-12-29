//go:build linux || darwin

package worker

import "syscall"

func hasSpace(path string, minBytes uint64) bool {
	var stat syscall.Statfs_t
	if syscall.Statfs(path, &stat) != nil || stat.Bsize <= 0 || stat.Bavail <= 0 {
		return false
	}
	return uint64(stat.Bavail) > (minBytes-1)/uint64(stat.Bsize)
}
