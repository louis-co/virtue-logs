package ingest

import "github.com/louis-co/open-vlogs/internal/logdata"

// Message selectors see scope and record fields before request extras.
// Resource labels and the event name belong to the stream. Keep just the
// winning occurrence and the value it replaced, even for repeated keys.
type otlpMessage struct {
	ranks                         map[string]int
	decolorize                    []string
	explicit, key, text, previous string
	shadowed, explicitFirst       bool
}

func newOTLPMessage(o *Options) *otlpMessage {
	if len(o.MsgFields) == 0 {
		return nil
	}
	ranks := make(map[string]int, len(o.MsgFields))
	for i, k := range o.MsgFields {
		if _, exists := ranks[k]; !exists && !logdata.Matches(o.IgnoreFields, k) {
			ranks[k] = i
		}
	}
	return &otlpMessage{ranks: ranks, decolorize: o.DecolorizeFields}
}

func (m *otlpMessage) observe(key, value, previous string) {
	if key == m.key {
		m.shadowed = true
	}
	if value == "" {
		return
	}
	if key == "_msg" && m.explicit == "" {
		m.explicit = value
	}
	rank, ok := m.ranks[key]
	if !ok || m.key != "" && rank >= m.ranks[m.key] {
		return
	}
	if logdata.Matches(m.decolorize, key) {
		value = ansiPattern.ReplaceAllString(value, "")
		if value == "" {
			return
		}
	}
	m.key, m.text, m.previous = key, value, previous
	m.shadowed = false
	m.explicitFirst = m.explicit != ""
}

func (m *otlpMessage) resolve(labels map[string]string) *senderMessage {
	if m == nil {
		return nil
	}
	result := &senderMessage{text: m.text}
	if !m.shadowed {
		result.source, result.previous = m.key, m.previous
	}
	if labels["_msg"] != "" {
		result.text = labels["_msg"]
	} else if m.explicitFirst || m.key == "" {
		result.text = m.explicit
	}
	return result
}
