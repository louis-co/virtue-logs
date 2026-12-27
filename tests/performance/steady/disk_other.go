//go:build !linux && !darwin

package main

import (
	"errors"
	"os"
)

func freeDiskBytes(string) (uint64, error) {
	return 0, errors.New("free disk space inspection is unsupported on this OS")
}

func fileAllocatedBytes(info os.FileInfo) int64 {
	return info.Size()
}
