//go:build !darwin && !linux && !freebsd && !openbsd

package membudget

func hostMemory() int64 { return 0 }
