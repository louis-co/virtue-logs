package store

import (
	"os"

	"golang.org/x/sys/unix"
)

func adviseRandom(f *os.File) {
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_RANDOM)
}

func adviseStream(f *os.File) {
	// NOREUSE allows newer kernels to discount this one-pass workload in
	// page replacement without forcibly evicting another query's hot pages.
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
	_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_NOREUSE)
}
