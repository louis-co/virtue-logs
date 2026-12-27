package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

func (s *Server) registerElastic(mux *http.ServeMux) {
	bulk := s.HTTP("elasticsearch", elasticBulk)
	version := s.ElasticVersion
	if version == "" {
		version = "8.9.0"
	}
	product, _ := json.Marshal(map[string]map[string]string{"version": {"number": version}})
	for _, base := range []string{"/insert/elasticsearch", "/insert/opensearch"} {
		handler := func(w http.ResponseWriter, r *http.Request) {
			path := strings.Trim(strings.TrimPrefix(r.URL.Path, base), "/")
			w.Header().Set("X-Elastic-Product", "Elasticsearch")
			if path == "_bulk" || (strings.HasSuffix(path, "/_bulk") && strings.Count(path, "/") == 1) {
				bulk(w, r)
				return
			}
			// Shippers probe compatibility before sending any data. Reply only
			// to known setup requests. Never acknowledge search or document APIs.
			read := r.Method == http.MethodGet || r.Method == http.MethodHead
			var reply string
			prefix, _, _ := strings.Cut(path, "/")
			switch {
			case read && path == "":
				reply = string(product)
			case read && path == "_license":
				reply = `{"license":{"type":"oss","status":"active","expiry_date_in_millis":4000000000000}}`
			case read && path == "_cluster/health":
				if s.Write == nil {
					http.Error(w, "ingestion unavailable", http.StatusServiceUnavailable)
					return
				}
				reply = `{"status":"green","timed_out":false}`
			case read && (prefix == "_nodes" || prefix == "_rollup"):
				reply = "{}"
			case (read || r.Method == http.MethodPut) && elasticSetupPath(path, prefix):
				// These settings have no effect on an append-only log store.
				// Clients may send setup requests even when templates aren't used.
				reply = "{}"
			default:
				http.Error(w, "unsupported Elasticsearch operation", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if r.Method != http.MethodHead {
				_, _ = io.WriteString(w, reply)
			}
		}
		mux.HandleFunc(base, handler)
		mux.HandleFunc(base+"/", handler)
	}
	mux.HandleFunc("/_bulk", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Elastic-Product", "Elasticsearch")
		bulk(w, r)
	})
}

func elasticSetupPath(path, prefix string) bool {
	switch prefix {
	case "_index_template", "_template", "_component_template":
		return true
	}
	return path == "_ilm/policy" || strings.HasPrefix(path, "_ilm/policy/") ||
		path == "_ingest/pipeline" || strings.HasPrefix(path, "_ingest/pipeline/")
}

func elasticBulk(b *Batch, w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet, http.MethodHead:
		// A readiness probe should never write the request body.
		if r.Method == http.MethodGet {
			elasticResults(w, 0, 0)
		}
		return nil
	case http.MethodPut, http.MethodPost:
	default:
		w.Header().Set("Allow", "POST, PUT, GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return nil
	}
	start := time.Now()
	reader := newJSONLineReader(r.Body, b.LineLimit())
	count := 0
	fail := func(err error) error {
		if b.WriteError() == nil {
			b.Skip(err)
		}
		return fmt.Errorf("bulk record %d on line %d: %w", count+1, reader.line, err)
	}
	for {
		line, err := reader.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(err)
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if err := elasticAction(line); err != nil {
			return fail(err)
		}
		doc, err := reader.next()
		if err == io.EOF {
			return fail(errors.New("missing document after create or index"))
		}
		if err != nil {
			return fail(err)
		}
		fields, err := b.Fields(doc)
		if err != nil {
			return fail(err)
		}
		if err := b.Add(Record{Fields: fields}); err != nil {
			return fail(err)
		}
		count++
	}
	// A sender expects one item per action. The reference uses a create
	// result for both actions. Keeping just the count avoids an unbounded
	// response buffer even for a continuous bulk stream.
	b.AfterCommit(func(w http.ResponseWriter) {
		elasticResults(w, count, time.Since(start).Milliseconds())
	})
	return nil
}

func elasticAction(line []byte) error {
	var command map[string]json.RawMessage
	if err := json.Unmarshal(line, &command); err != nil {
		return fmt.Errorf("invalid bulk action: %w", err)
	}
	if len(command) == 1 {
		for op, meta := range command {
			if (op == "create" || op == "index") && len(meta) > 0 && meta[0] == '{' {
				return nil
			}
		}
	}
	return errors.New("expected a create or index action with an object of metadata")
}

func elasticResults(w http.ResponseWriter, count int, took int64) {
	out := bufio.NewWriterSize(w, 16<<10)
	if _, err := fmt.Fprintf(out, `{"took":%d,"errors":false,"items":[`, took); err != nil {
		return
	}
	for i := 0; i < count; i++ {
		if i != 0 {
			if err := out.WriteByte(','); err != nil {
				return
			}
		}
		if _, err := out.WriteString(`{"create":{"status":201}}`); err != nil {
			return
		}
	}
	_, _ = out.WriteString("]}")
	_ = out.Flush()
}
