package worker

import (
	"syscall"
	"unsafe"
)

var diskFreeSpace = syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW")

func hasSpace(path string, minBytes uint64) bool {
	dir, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	var available uint64
	ok, _, _ := diskFreeSpace.Call(uintptr(unsafe.Pointer(dir)), uintptr(unsafe.Pointer(&available)), 0, 0)
	return ok != 0 && available >= minBytes
}
