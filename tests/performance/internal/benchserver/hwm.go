package benchserver

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Linux wait4 can include RSS inherited from the driver before exec.
// VmHWM belongs to the server's current address space and disappears at exit.
func linuxPeakRSS(pid int) (int64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(data)) {
		if value, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			fields := strings.Fields(value)
			if len(fields) == 2 && fields[1] == "kB" {
				kb, err := strconv.ParseUint(fields[0], 10, 53)
				if err == nil && kb > 0 {
					return int64(kb) * 1024, nil
				}
			}
			break
		}
	}
	return 0, fmt.Errorf("missing or invalid VmHWM for server pid %d", pid)
}
