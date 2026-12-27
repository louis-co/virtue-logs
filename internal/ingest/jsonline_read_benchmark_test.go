package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Count successful socket reads on the server side, including HTTP headers.
// A request body Read can return buffered data without a socket read.
type readBenchListener struct {
	net.Listener
	connections, reads atomic.Int64
}

type readBenchConn struct {
	net.Conn
	reads *atomic.Int64
}

func (l *readBenchListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.connections.Add(1)
	return &readBenchConn{c, &l.reads}, nil
}

func (c *readBenchConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.reads.Add(1)
	}
	return n, err
}

// BenchmarkJSONLineReadKeepAlive uses real local HTTP/1.1 connections.
// Allocations include both ends and the registered ingestion handler. The
// sink counts received rows and deliberately excludes storage and indexing.
func BenchmarkJSONLineReadKeepAlive(b *testing.B) {
	for _, kind := range []string{"Service", "EightWriters", "Chunked", "Gzip", "Wide", "Single"} {
		b.Run(kind, func(b *testing.B) {
			n, writers := 1000, 1
			if kind == "Single" {
				n = 1
			}
			if kind == "EightWriters" {
				writers = 8
			}
			body := jsonWorkload(kind, n)
			if kind == "Gzip" {
				var encoded bytes.Buffer
				zw := gzip.NewWriter(&encoded)
				if _, err := zw.Write(body); err != nil {
					b.Fatal(err)
				}
				if err := zw.Close(); err != nil {
					b.Fatal(err)
				}
				body = encoded.Bytes()
			}
			var rows atomic.Int64
			s := &Server{
				Write: func(_ context.Context, _ logdata.Tenant, r []logdata.Row) error {
					rows.Add(int64(len(r)))
					return nil
				},
				WritePacked: func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
					rows.Add(int64(len(p.Rows)))
					return nil
				},
			}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			ts := httptest.NewUnstartedServer(mux)
			listener := &readBenchListener{Listener: ts.Listener}
			ts.Listener = listener
			ts.Start()
			defer ts.Close()
			tr := &http.Transport{MaxConnsPerHost: writers, MaxIdleConnsPerHost: writers, DisableCompression: true}
			defer tr.CloseIdleConnections()
			client := &http.Client{Transport: tr, Timeout: 15 * time.Second}
			url := ts.URL + "/insert/jsonline?_stream_fields=service,region"
			expected := strconv.Itoa(n)
			send := func() error {
				req, err := http.NewRequestWithContext(b.Context(), http.MethodPost, url, bytes.NewReader(body))
				if err != nil {
					return err
				}
				req.Header.Set("Content-Type", "application/x-ndjson")
				if kind == "Chunked" {
					req.ContentLength = -1
				}
				if kind == "Gzip" {
					req.Header.Set("Content-Encoding", "gzip")
				}
				resp, err := client.Do(req)
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				if _, err = io.Copy(io.Discard, resp.Body); err != nil {
					return err
				}
				if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Open-VLogs-Ingested") != expected || resp.Header.Get("X-Open-VLogs-Skipped") != "0" {
					return fmt.Errorf("HTTP %s, headers %v", resp.Status, resp.Header)
				}
				return nil
			}
			run := func(requests int) {
				var wg sync.WaitGroup
				for i := range writers {
					wg.Go(func() {
						for j := i; j < requests; j += writers {
							if err := send(); err != nil {
								b.Error(err)
								return
							}
						}
					})
				}
				wg.Wait()
			}
			run(writers) // Open the reusable connections outside the timer.
			initialReads := listener.reads.Load()
			rows.Store(0)
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			b.ResetTimer()
			run(b.N)
			b.StopTimer()
			if got := rows.Load(); got != int64(n)*int64(b.N) {
				b.Fatalf("got %d events, want %d", got, n*b.N)
			}
			if count := listener.connections.Load(); count > int64(writers) {
				b.Fatalf("keep-alive failed: %d connections for %d writers", count, writers)
			}
			b.ReportMetric(float64(listener.reads.Load()-initialReads)/float64(b.N), "reads/op")
			b.ReportMetric(float64(rows.Load())/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
