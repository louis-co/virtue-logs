//go:build darwin || linux

package store

import (
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

func mapReadOnly(file *os.File, off int64, size int, random bool) ([]byte, error) {
	// A read-only shared view reflects changes to the backing file. A private
	// mapping may retain stale pages after a truncate on macOS.
	b, err := unix.Mmap(int(file.Fd()), off, size, unix.PROT_READ, unix.MAP_SHARED)
	if err == nil && random {
		_ = unix.Madvise(b, unix.MADV_RANDOM)
	}
	return b, err
}
func unmapWindow(b []byte) error { return unix.Munmap(b) }

func residentPages(b []byte) []byte {
	// x/sys/unix has no mincore wrapper. Both platforms return one byte per
	// page, with bit 0 indicating residency. The mapping starts on a page
	// boundary and remains owned by this scan through the syscall.
	pages := make([]byte, (len(b)+pageSize-1)/pageSize)
	_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&pages[0])))
	runtime.KeepAlive(b)
	runtime.KeepAlive(pages)
	if errno != 0 {
		return nil
	}
	return pages
}
