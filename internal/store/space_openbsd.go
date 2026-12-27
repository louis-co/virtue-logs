package store

import "golang.org/x/sys/unix"

func filesystemBlocks(st *unix.Statfs_t) (available, total, size int64) {
	return st.F_bavail, int64(st.F_blocks), int64(st.F_bsize)
}
