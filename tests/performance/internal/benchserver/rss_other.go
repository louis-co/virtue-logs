//go:build !linux && !darwin

package benchserver

import "os"

func peakRSS(*os.ProcessState) int64 { return 0 }
