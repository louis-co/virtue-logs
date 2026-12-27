package collector

import (
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// The portable Stat_t lacks birth time on Linux. Match statx against
// the device and inode we inspected and never follow a link substitution.
func fileBirth(path string, handle *os.File, info os.FileInfo) int64 {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0
	}
	fd, flags := unix.AT_FDCWD, unix.AT_SYMLINK_NOFOLLOW
	if handle != nil {
		fd, path, flags = int(handle.Fd()), "", unix.AT_EMPTY_PATH
	}
	const fields = unix.STATX_BTIME | unix.STATX_INO | unix.STATX_TYPE
	var x unix.Statx_t
	if unix.Statx(fd, path, flags, fields, &x) != nil || x.Mask&fields != fields || x.Mode&unix.S_IFMT != unix.S_IFREG ||
		st.Ino != x.Ino || uint64(st.Dev) != unix.Mkdev(x.Dev_major, x.Dev_minor) {
		return 0
	}
	return birthNanos(x.Btime.Sec, int64(x.Btime.Nsec))
}
