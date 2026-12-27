package ingest

import "strings"

// SyslogBatchSlots counts the maximum simultaneous syslog batches outside
// the HTTP/gRPC admission gate. ListenSyslog runs one reader per datagram
// socket and permits up to 1024 connections per stream listener by default.
func (f *SystemFlags) SyslogBatchSlots() int64 {
	const streamConnections = 1024
	slots := int64(len(f.udp.args["listenAddr"])) + streamConnections*int64(len(f.tcp.args["listenAddr"]))
	for _, addr := range f.unix.args["listenAddr"] {
		if strings.HasPrefix(addr, "unixgram:") {
			slots++
		} else {
			slots += streamConnections
		}
	}
	return slots
}
