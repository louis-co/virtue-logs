//go:build !openbsd

package store

import "golang.org/x/sys/unix"

func filesystemBlocks(st *unix.Statfs_t) (available, total, size int64) {
	return int64(st.Bavail), int64(st.Blocks), int64(st.Bsize)
}
