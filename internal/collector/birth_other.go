//go:build !darwin && !freebsd && !linux && !openbsd

package collector

import "os"

func fileBirth(_ string, _ *os.File, _ os.FileInfo) int64 { return 0 }
