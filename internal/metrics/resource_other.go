//go:build !darwin && !linux && !freebsd && !openbsd

package metrics

func appendResourceUsage(*Report) {}
