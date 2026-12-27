package ingest

import (
	"fmt"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"google.golang.org/protobuf/encoding/protowire"
)

// Loki's public push schema consists of repeated streams (1), each with
// serialized labels (1), repeated entries (2) and an optional sender hash (3).
// Use the wire library so a reader can process an entry at a time, independently
// of Grafana's server and query dependencies.
func (p *lokiPush) parseProtobuf(data []byte) error {
	return lokiBytes(data, 1<<1, func(_ protowire.Number, stream []byte) error {
		// A protobuf field may appear in any order. Find the labels before
		// emitting entries, without retaining a separate slice of all entries.
		labels := map[string]string{}
		err := lokiBytes(stream, 1<<1, func(_ protowire.Number, raw []byte) error {
			if len(raw) > p.batch.LineLimit() {
				return fmt.Errorf("oversized Loki labels")
			}
			var err error
			labels, err = logdata.ParseStream(string(raw))
			return err
		})
		if err != nil {
			return err
		}
		st := p.stream(labels)
		return lokiBytes(stream, 1<<2, func(_ protowire.Number, entry []byte) error {
			return st.protoEntry(entry)
		})
	})
}

func (s lokiStream) protoEntry(entry []byte) error {
	var ts int64
	var line string
	var metadata map[string]string
	var metadataSize int
	var beforeMsg []string
	limit := s.push.batch.LineLimit()
	// Timestamp, line and structured metadata are the write side fields.
	// Parsed labels (4) belong to query processing and are ignored.
	err := lokiBytes(entry, 1<<1|1<<2|1<<3, func(field protowire.Number, raw []byte) error {
		switch field {
		case 1:
			var err error
			ts, err = lokiTimestamp(raw)
			return err
		case 2:
			if len(raw) > limit {
				return fmt.Errorf("oversized Loki log line")
			}
			line = string(raw)
		case 3:
			metadataSize += len(raw)
			if metadataSize > limit {
				return fmt.Errorf("oversized structured metadata")
			}
			var name, value string
			err := lokiBytes(raw, 1<<1|1<<2, func(n protowire.Number, b []byte) error {
				if n == 1 {
					name = string(b)
				} else {
					value = string(b)
				}
				return nil
			})
			if err != nil {
				return err
			}
			if name != "" {
				if metadata == nil {
					metadata = map[string]string{}
				}
				if len(s.push.msgFields) > 0 && metadata["_msg"] == "" && name != "_msg" {
					beforeMsg = append(beforeMsg, name)
				}
				metadata[name] = value
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return s.add(ts, line, metadata, beforeMsg)
}

// Timestamps are google.protobuf.Timestamp messages. Reject noncanonical nanos
// and seconds outside the signed nanosecond range instead of wrapping in 2262.
func lokiTimestamp(data []byte) (int64, error) {
	var sec, nanos int64
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		data = data[n:]
		if num == 1 || num == 2 {
			if typ != protowire.VarintType {
				return 0, fmt.Errorf("invalid Loki timestamp encoding")
			}
			v, size := protowire.ConsumeVarint(data)
			if size < 0 {
				return 0, protowire.ParseError(size)
			}
			if num == 1 {
				sec = int64(v)
			} else {
				nanos = int64(v)
			}
			data = data[size:]
			continue
		}
		size := protowire.ConsumeFieldValue(num, typ, data)
		if size < 0 {
			return 0, protowire.ParseError(size)
		}
		data = data[size:]
	}
	if nanos < 0 || nanos >= 1e9 {
		return 0, fmt.Errorf("invalid Loki timestamp nanoseconds")
	}
	t := time.Unix(sec, nanos)
	ts := t.UnixNano()
	if !time.Unix(0, ts).Equal(t) {
		return 0, fmt.Errorf("Loki timestamp outside nanosecond range")
	}
	return ts, nil
}

// Read selected length-delimited fields and skip unknown extensions. All byte
// slices borrow storage from the request and are consumed before it is released.
func lokiBytes(data []byte, fields uint64, visit func(protowire.Number, []byte) error) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		if !num.IsValid() {
			return fmt.Errorf("invalid protobuf field number")
		}
		data = data[n:]
		if fields&(1<<num) == 0 {
			n = protowire.ConsumeFieldValue(num, typ, data)
			if n < 0 {
				return protowire.ParseError(n)
			}
			data = data[n:]
			continue
		}
		if typ != protowire.BytesType {
			return fmt.Errorf("expected bytes at protobuf field %d", num)
		}
		raw, n := protowire.ConsumeBytes(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		if err := visit(num, raw); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}
