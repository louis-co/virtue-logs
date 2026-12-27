package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/klauspost/compress/s2"
)

// The optional second workload uses the upstream generator as a separate
// executable. Only its original JSON lines enter either server. During
// setup independently compute answers and index file spans, not log rows.
type sourceInfo struct {
	// Claim a generator revision only for prefixes reproduced byte-for-byte.
	StagedBytes      int64  `json:"staged_bytes,omitempty"`
	PackedBatches    int    `json:"s2_batches,omitempty"`
	VerifiedRevision string `json:"verified_generator_revision,omitempty"`
	SHA256           string `json:"input_sha256"`
	Bytes            int64  `json:"input_bytes"`
	App              string `json:"query_app"`
}
type fileBatch struct {
	offset int64
	size   int
	packed int
	sum    [32]byte
}
type corpus struct {
	info                    sourceInfo
	file                    *os.File
	batches                 []fileBatch
	streams                 int
	byApp, byMinute         map[string]int
	errors, program, needle recentLines
	samples                 []map[string]string
}

type recentLines struct {
	n     int
	lines [100][]byte
}

func (q *recentLines) add(line []byte) {
	i := q.n % len(q.lines)
	q.lines[i] = append(q.lines[i][:0], line...)
	q.n++
}

func (q *recentLines) latest(limit int) ([]map[string]string, error) {
	out := make([]map[string]string, min(q.n, limit, len(q.lines)))
	for i := range out {
		m, err := eventFields(q.lines[(q.n-1-i)%len(q.lines)])
		if err != nil {
			return nil, err
		}
		out[i] = m
	}
	return out, nil
}

// Use JSON numbers verbatim and normalize only the fields specified by
// the insert URL. Compute the expected stream from the two source labels.
func eventFields(line []byte) (map[string]string, error) {
	d := json.NewDecoder(bytes.NewReader(line))
	d.UseNumber()
	var m map[string]any
	if err := d.Decode(&m); err != nil {
		return nil, err
	}
	fields := make(map[string]string, len(m)+1)
	for k, v := range m {
		if k == "timestamp" {
			k = "_time"
		} else if k == "message" {
			k = "_msg"
		}
		switch x := v.(type) {
		case string:
			if x != "" {
				fields[k] = x
			}
		case json.Number:
			fields[k] = x.String()
		default:
			return nil, fmt.Errorf("unexpected upstream field %q", k)
		}
	}
	fields["_stream"] = fmt.Sprintf("{app=%q,host=%q}", fields["app"], fields["host"])
	return fields, nil
}

var programWord = regexp.MustCompile(`\bprogram\b`)

func (w *workloadSpec) loadCorpus(ctx context.Context, f *os.File) error {
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return errors.New("upstream NDJSON must be a regular file")
	}
	return w.indexCorpus(ctx, f, f, 0)
}

// For a pipe, stage each HTTP body once outside the timer. Reserve
// the unused tail of the existing request buffer for the S2 block.
// If it cannot fit there, store that batch verbatim. Both paths still
// digest every decoded body against the original before sending.
func (w *workloadSpec) indexCorpus(ctx context.Context, src io.Reader, f *os.File, reserve uint64) error {
	stage := reserve != 0
	var scratch []byte
	if stage {
		scratch = make([]byte, s2.MaxEncodedLen(w.batchSize*maxRowBuffer))
	}
	cr := &corpus{file: f, batches: make([]fileBatch, w.numBatches), byApp: map[string]int{}, byMinute: map[string]int{}}
	streams := make(map[[2]string]struct{})
	end := w.timestamp(w.rows).Add(-w.step / 2)
	reader := bufio.NewReaderSize(src, 256<<10)
	hash := sha256.New()
	data := make([]byte, 0, w.batchSize*maxRowBuffer)
	for j := range cr.batches {
		if err := ctx.Err(); err != nil {
			return err
		}
		first, count := w.batchRange(j)
		data = data[:0]
		for k := range count {
			i := first + k
			line, err := reader.ReadSlice('\n')
			if err != nil {
				return fmt.Errorf("reading upstream line %d: %w", i+1, err)
			}
			if len(data)+len(line) > count*maxRowBuffer {
				return fmt.Errorf("oversized upstream batch %d", j)
			}
			data = append(data, line...)
			var r struct{ Timestamp, Host, App, Level, Message string }
			if err = json.Unmarshal(line, &r); err != nil {
				return fmt.Errorf("upstream line %d: %w", i+1, err)
			}
			ts := w.timestamp(i)
			if ts.Format(time.RFC3339Nano) != r.Timestamp || r.Host == "" || r.App == "" || r.Level == "" || r.Message == "" {
				return fmt.Errorf("unexpected upstream schema or timestamp at line %d", i+1)
			}
			streams[[2]string{r.Host, r.App}] = struct{}{}
			if len(streams) > totalStreams {
				return errors.New("more than 5000 upstream streams")
			}
			if i == 0 {
				cr.info.App = r.App
			}
			age := end.Sub(ts)
			if age < time.Hour {
				if r.Level == "error" {
					cr.byApp[r.App]++
					if age < 5*time.Minute {
						cr.errors.add(line)
					}
				}
				if programWord.MatchString(r.Message) {
					cr.program.add(line)
				}
				cr.byMinute[ts.Truncate(time.Minute).Format(time.RFC3339Nano)]++
			}
			if bytes.Contains([]byte(r.Message), []byte("7f3c9a2e-bench-needle")) {
				cr.needle.add(line)
			}
			if i == 0 || i == w.rows/4 || i == w.rows/2 || i == 3*w.rows/4 || i == w.rows-1 {
				fields, e := eventFields(line)
				if e != nil {
					return e
				}
				cr.samples = append(cr.samples, fields)
			}
		}
		hash.Write(data)
		b := fileBatch{offset: cr.info.Bytes, size: len(data), sum: sha256.Sum256(data)}
		if stage {
			b.offset = cr.info.StagedBytes
			out := data
			if v := s2.EncodeBetter(scratch, data); len(v) < len(data) && len(v) <= cap(data)-len(data) {
				out = v
				b.packed = len(v)
				cr.info.PackedBatches++
			}
			if _, err := checkMinFreeSpace(f.Name(), reserve+uint64(len(out)), freeDiskBytes); err != nil {
				return err
			}
			if _, err := f.Write(out); err != nil {
				return err
			}
			cr.info.StagedBytes += int64(len(out))
		}
		cr.batches[j] = b
		cr.info.Bytes += int64(len(data))
	}
	if stage {
		if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
			if err != nil {
				return err
			}
			return errors.New("expected exactly -rows lines on standard input")
		}
		if err := f.Sync(); err != nil {
			return err
		}
	}
	if cr.needle.n != 0 {
		return errors.New("unexpected needle in upstream source")
	}
	cr.streams = len(streams)
	cr.info.SHA256 = hex.EncodeToString(hash.Sum(nil))
	const rev = "7f1a6921b2abcc82b14ca98f4bb24ad0abe6a732"
	if sum, ok := map[int]string{
		64000:    "63d32992a655b319ba15ce0f1813f357b0b42b0f49754d44aedc42c063e13ebd",
		1200000:  "875a5df49fe3692635dc3bdeca1844f81e4f2bb86f764a6519b24cc02a7ccf98",
		4800000:  "3f950a5daa88588482e271d7b50fbadc5a11d3028a4c2dc8321d42b995109ae9",
		25000000: "487dc849445cabbe3db7f9ce645b49f1c04283cd633d1a3ada24b64f7641f8dc",
	}[w.rows]; ok && sum == cr.info.SHA256 {
		cr.info.VerifiedRevision = rev
	}
	w.corpus = cr
	return nil
}

func groupedCounts(key string, counts map[string]int) []map[string]string {
	out := make([]map[string]string, 0, len(counts))
	for k, n := range counts {
		out = append(out, map[string]string{key: k, "hits": strconv.Itoa(n)})
	}
	return out
}

func (cr *corpus) readBatch(b fileBatch, dst []byte) error {
	if b.packed == 0 {
		_, err := cr.file.ReadAt(dst, b.offset)
		return err
	}
	if b.size != len(dst) || b.packed > cap(dst)-len(dst) {
		return errors.New("invalid staged batch bounds")
	}
	src := dst[len(dst) : len(dst)+b.packed]
	if _, err := cr.file.ReadAt(src, b.offset); err != nil {
		return err
	}
	if n, err := s2.DecodedLen(src); err != nil || n != b.size {
		return errors.New("invalid staged batch length")
	}
	_, err := s2.Decode(dst[:len(dst):len(dst)], src)
	return err
}
