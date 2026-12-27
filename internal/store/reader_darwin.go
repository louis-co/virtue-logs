package store

import (
	"os"

	"golang.org/x/sys/unix"
)

func adviseRandom(f *os.File) {
	_, _ = unix.FcntlInt(f.Fd(), unix.F_RDAHEAD, 0)
}

func adviseStream(f *os.File) {
	_, _ = unix.FcntlInt(f.Fd(), unix.F_NOCACHE, 1)
}
