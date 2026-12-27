package collector

import (
	"errors"
	"os"
)

// Only these bounded, static messages and label values leave the collector.
// Filesystem errors can contain user data, paths and authentication details.
type pauseReason struct {
	code, hint string
}

func (p *pauseReason) Error() string { return p.hint }

var (
	errBlockSize = &pauseReason{"block_size", "encoded log line exceeds remote write block limit, check remoteWrite.maxBlockSize or select native delivery"}
	errJSONSize  = &pauseReason{"json_line_size", "encoded log line exceeds remoteWrite.maxJSONLineSize, check receiver limits or select native delivery"}
	errEncoding  = &pauseReason{"wire_encoding", "cannot encode a log in the selected remote format"}
	errGlobRoot  = &pauseReason{"glob_root", "point the wildcard at a real directory instead of a link or file"}
	podDiscovery = &pauseReason{"kubernetes_api", "check Kubernetes API reachability, trust and discovery permissions"}
	logAccess    = &pauseReason{"log_access", "check read and directory traversal permissions on the log mount"}
	openLimit    = &pauseReason{"file_limit", "check the open file limit and rotated files"}
	queueFull    = &pauseReason{"queue_full", "check destination delivery and the queue disk limit"}
	positions    = &pauseReason{"checkpoint", "check checkpoint directory permissions and free disk space"}
	fileIO       = &pauseReason{"collection", "check local file and queue I/O"}
)

func pauseFor(err error) *pauseReason {
	var reason *pauseReason
	switch {
	case err == nil:
		return nil
	case errors.As(err, &reason):
		return reason
	case errors.Is(err, os.ErrPermission):
		return logAccess
	case errors.Is(err, errFileLimit):
		return openLimit
	case errors.Is(err, ErrFull):
		return queueFull
	default:
		return fileIO
	}
}

func (f *Files) reportStatus(err error) {
	reason := pauseFor(err)
	previous := f.stats.paused.Swap(reason)
	if reason != nil {
		f.stats.Failures.Add(1)
	}
	if f.cfg.StatusChange == nil || previous == reason {
		return
	}
	hint := ""
	if reason != nil {
		hint = reason.hint
	}
	f.cfg.StatusChange(f.protocol, hint)
}
