package collector

import (
	"crypto/sha256"
	"fmt"
)

// A flush can accept stdout while an earlier stderr fragment still needs
// its closing line. Bind the acknowledgment to both the original bytes and
// their decoded boundaries. A changed input or grouping must never cause a
// different record to be skipped on retry.
func replayHash(data []byte, events []frame, start int) string {
	h := sha256.New()
	h.Write(data[start:events[len(events)-1].end])
	for _, e := range events {
		fmt.Fprintf(h, "/%d/%t/%t", e.end-start, e.invalid, e.safe)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (cp checkpoint) replayCount(data []byte, events []frame) int {
	if cp.ReplayBytes > 0 {
		for i, e := range events {
			if e.end == cp.ReplayBytes && !e.safe && replayHash(data, events[:i+1], 0) == cp.ReplayHash {
				return i + 1
			}
		}
	}
	return 0
}

// Keep the cursor at a decoder boundary. For ordinary and multiline
// records the final accepted event is itself that boundary.
func (cp *checkpoint) advance(buf []byte, prefix int64, events []frame, end int, discarding bool) {
	cp.ReplayBytes, cp.ReplayHash = 0, ""
	safe := len(events)
	for safe > 0 && !events[safe-1].safe {
		safe--
	}
	if safe < len(events) {
		start := 0
		if safe > 0 {
			start = events[safe-1].end
		}
		cp.ReplayBytes = end - start
		cp.ReplayHash = replayHash(buf[prefix:], events[safe:], start)
		end = start
	}
	if end > 0 {
		cp.Offset += int64(end)
		cp.Anchor = anchorFor(buf[:prefix+int64(end)])
		cp.SkipLong = discarding
		cp.PrefixBytes, cp.PrefixHash = 0, ""
	}
}
