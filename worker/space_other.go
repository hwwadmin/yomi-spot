//go:build !linux && !darwin && !windows

package worker

// 显式指定磁盘阈值但平台无法检查时不发放本地执行容量。
func hasSpace(string, uint64) bool { return false }
