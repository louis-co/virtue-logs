package collector

import "github.com/louis-co/open-vlogs/internal/logdata"

// Account for the complete outbound representation, including the JSON
// delimiter. The receiver counts this byte before stripping the newline.
func (q *Queue) lineLimit(format string, n int) *pauseReason {
	if n > q.blockSize {
		return errBlockSize
	}
	if format == "jsonline" && q.jsonLineSize > 0 && n > q.jsonLineSize {
		return errJSONSize
	}
	return nil
}

// File rejections must not be counted as malformed source lines. They
// retain the normalized event until the caller can handle its disposition.
type fileRefusal struct {
	cause  *pauseReason
	tenant logdata.Tenant
	row    logdata.Row
}

func (r *fileRefusal) Error() string { return r.cause.Error() }
func (r *fileRefusal) Unwrap() error { return r.cause }

func (q *Queue) checkFileRow(tenant logdata.Tenant, row logdata.Row) error {
	// Destination configuration is immutable. Only the selected shard is
	// relevant. Replicas must all be able to represent an event before
	// publishing any of them, even when disk overflow is optional.
	targets := q.targets
	if q.shard {
		i := q.shardFor(tenant, row)
		targets = targets[i : i+1]
	}
	var json, native bool
	for _, target := range targets {
		format := target.cfg.Format
		if format == "native" {
			if native {
				continue
			}
			native = true
		} else {
			if json {
				continue
			}
			json = true
		}
		line, err := wireRecord(tenant, row, format)
		if err != nil {
			return &fileRefusal{errEncoding, tenant, row}
		}
		if reason := q.lineLimit(format, len(line)); reason != nil {
			return &fileRefusal{reason, tenant, row}
		}
	}
	return nil
}
