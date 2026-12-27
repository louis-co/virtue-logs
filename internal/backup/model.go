// Package backup copies immutable Open VLogs snapshots into portable,
// independently verifiable tar archives. It never opens a live data directory.
package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"strings"
	"time"
)

const (
	formatName     = "open-vlogs-snapshot"
	version        = 1
	metadataName   = "OPEN-VLOGS.json"
	checksumName   = "OPEN-VLOGS.sha256"
	maxMetadata    = 32 << 20
	maxDayManifest = 8 << 20
	maxDays        = 36526
	maxFiles       = 200000
	tarBlock       = 512
)

var (
	partName     = regexp.MustCompile(`^part-[0-9]{1,20}\.ovl$`)
	snapshotName = regexp.MustCompile(`^[0-9]{14}-[0-9]{1,20}$`)
	sumPattern   = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

type Options struct {
	Archive        string
	Prefix         string
	ExpectedSHA256 string
	MaxBytes       int64
	Retention      time.Duration
	DryRun         bool
}
type CreateOptions struct {
	Options
	Snapshots []string
	Source    *Source
}
type Report struct {
	Version      int             `json:"version"`
	Created      time.Time       `json:"created"`
	DryRun       bool            `json:"dry_run"`
	Verified     bool            `json:"payload_verified"`
	SHA256       string          `json:"archive_sha256,omitempty"`
	ArchiveBytes int64           `json:"archive_bytes"`
	Bytes        int64           `json:"selected_bytes"`
	Rows         int64           `json:"selected_rows"`
	Tenants      []TenantSummary `json:"tenants,omitzero"`
	Partitions   []Summary       `json:"partitions"`
	Warnings     []string        `json:"warnings,omitempty"`
}

// Live dry runs can enumerate partitions, but cannot infer the size of
// sealed parts or the number of durable rows. Never report these as zero.
func (r Report) MarshalJSON() ([]byte, error) {
	type report Report
	if !r.Created.IsZero() {
		return json.Marshal(report(r))
	}
	days := make([]map[string]string, len(r.Partitions))
	for i, p := range r.Partitions {
		days[i] = map[string]string{"day": p.Day}
	}
	return json.Marshal(struct {
		Version    int                 `json:"version"`
		DryRun     bool                `json:"dry_run"`
		Verified   bool                `json:"payload_verified"`
		Partitions []map[string]string `json:"partitions"`
		Warnings   []string            `json:"warnings"`
	}{r.Version, r.DryRun, r.Verified, days, r.Warnings})
}

type Summary struct {
	Day      string          `json:"day"`
	Snapshot string          `json:"snapshot,omitempty"`
	Rows     int64           `json:"rows"`
	Bytes    int64           `json:"bytes"`
	Files    int             `json:"files"`
	Tenants  []TenantSummary `json:"tenants,omitzero"`
}

type TenantSummary struct {
	Tenant string `json:"tenant"`
	Rows   int64  `json:"rows"`
}

type manifest struct {
	Format     string      `json:"format"`
	Version    int         `json:"version"`
	Created    time.Time   `json:"created"`
	Partitions []partition `json:"partitions"`
}
type partition struct {
	Day      string  `json:"day"`
	Snapshot string  `json:"snapshot"`
	Rows     int64   `json:"rows"`
	Files    []entry `json:"files"`
}
type entry struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
	Sum  string `json:"sha256"`
}

// The storage manifest is checked against the complete archive inventory.
// The list order is preserved exactly, including parts with duplicate rows.
type dayManifest struct {
	Format int
	Sealed uint64
	Parts  []string
}

func (o Options) validate() error {
	if _, err := localPath(o.Archive); err != nil {
		return err
	}
	if o.Prefix != "" {
		layout, ok := map[int]string{4: "2006", 6: "200601", 8: "20060102"}[len(o.Prefix)]
		if !ok {
			return errors.New("partition prefix must be YYYY, YYYYMM or YYYYMMDD")
		}
		if _, err := time.Parse(layout, o.Prefix); err != nil {
			return errors.New("invalid partition prefix")
		}
	}
	if o.ExpectedSHA256 != "" && !sumPattern.MatchString(o.ExpectedSHA256) {
		return errors.New("expected 64 lowercase SHA-256 hex digits")
	}
	if o.MaxBytes < 0 || o.Retention != 0 && (o.Retention < 24*time.Hour || o.Retention > 36525*24*time.Hour) {
		return errors.New("invalid transfer or retention bound")
	}
	return nil
}

func validDay(day string) bool {
	_, err := time.Parse("20060102", day)
	return len(day) == 8 && err == nil
}
func validSnapshot(name string) bool {
	if !snapshotName.MatchString(name) {
		return false
	}
	_, err := time.Parse("20060102150405", name[:14])
	return err == nil
}

func canonical[T any](b []byte, out *T) error {
	if err := json.Unmarshal(b, out); err != nil {
		return errors.New("invalid manifest JSON")
	}
	expected, err := json.Marshal(out)
	if err != nil || !bytes.Equal(b, expected) {
		return errors.New("noncanonical, duplicate or unknown manifest fields")
	}
	return nil
}
func parseDay(b []byte) (dayManifest, error) {
	var m dayManifest
	if err := canonical(b, &m); err != nil {
		return m, err
	}
	if m.Format != 1 || m.Parts == nil || len(m.Parts) > maxFiles || m.Sealed == math.MaxUint64 {
		return m, errors.New("invalid partition manifest or unsupported storage version")
	}
	seen := make(map[string]bool, len(m.Parts))
	for _, name := range m.Parts {
		if !partName.MatchString(name) || seen[name] {
			return m, errors.New("invalid or duplicate storage part")
		}
		seen[name] = true
	}
	return m, nil
}

func sumBytes(data []byte) string {
	b := sha256.Sum256(data)
	return hex.EncodeToString(b[:])
}
func checksum(data []byte) []byte { return []byte(sumBytes(data) + "  " + metadataName + "\n") }
func padding(n int64) int64       { return (tarBlock - n%tarBlock) % tarBlock }

func (m *manifest) summary(o Options, metadataLen int) (Report, error) {
	var r Report
	if m.Format != formatName || m.Version != version || m.Created.IsZero() || m.Created.Location() != time.UTC || len(m.Partitions) == 0 || len(m.Partitions) > maxDays || metadataLen > maxMetadata {
		return r, errors.New("invalid or unsupported backup manifest")
	}
	r.Version = m.Version
	r.Created = m.Created
	r.DryRun = o.DryRun
	r.ArchiveBytes = 2 * tarBlock
	addBytes := func(n int64) error {
		if n <= 0 || n > math.MaxInt64-r.ArchiveBytes-2*tarBlock {
			return errors.New("invalid backup byte count")
		}
		r.ArchiveBytes += tarBlock + n + padding(n)
		return nil
	}
	if err := addBytes(int64(metadataLen)); err != nil {
		return r, err
	}
	if err := addBytes(int64(len(checksum(nil)))); err != nil {
		return r, err
	}
	previous := ""
	totalFiles := 0
	for _, p := range m.Partitions {
		if !validDay(p.Day) || p.Day <= previous || !validSnapshot(p.Snapshot) || p.Rows < 0 || len(p.Files) == 0 {
			return r, errors.New("invalid, unordered or duplicate partition")
		}
		previous = p.Day
		totalFiles += len(p.Files)
		if totalFiles > maxFiles {
			return r, errors.New("backup contains too many files")
		}
		s := Summary{Day: p.Day, Snapshot: p.Snapshot, Rows: p.Rows, Files: len(p.Files)}
		seen := map[string]bool{}
		for i, e := range p.Files {
			if i == 0 && (e.Name != "manifest.json" || e.Size > maxDayManifest) || i > 0 && !partName.MatchString(e.Name) || seen[e.Name] || !sumPattern.MatchString(e.Sum) {
				return r, errors.New("invalid backup entry")
			}
			seen[e.Name] = true
			if err := addBytes(e.Size); err != nil {
				return r, err
			}
			s.Bytes += e.Size
		}
		if strings.HasPrefix(p.Day, o.Prefix) {
			if s.Rows > math.MaxInt64-r.Rows {
				return r, errors.New("invalid row count")
			}
			r.Rows += s.Rows
			r.Bytes += s.Bytes
			r.Partitions = append(r.Partitions, s)
		}
	}
	if len(r.Partitions) == 0 {
		return r, errors.New("no matching partitions")
	}
	if o.MaxBytes > 0 && r.Bytes > o.MaxBytes {
		return r, fmt.Errorf("selected data needs %d bytes, above limit %d", r.Bytes, o.MaxBytes)
	}
	r.retentionWarning(o.Retention, time.Now().UTC())
	return r, nil
}
func (r *Report) retentionWarning(retention time.Duration, now time.Time) {
	if retention == 0 {
		retention = 7 * 24 * time.Hour
	}
	if len(r.Partitions) == 0 || r.Partitions[0].Day >= now.Add(-retention).UTC().Format("20060102") {
		return
	}
	day, _ := time.Parse("20060102", r.Partitions[0].Day)
	days := int(now.Sub(day)/(24*time.Hour)) + 1
	warning := fmt.Sprintf("oldest partition %s falls outside the planned %s retention. The server will refuse first startup with that setting", r.Partitions[0].Day, retention)
	if days <= 36525 {
		warning += fmt.Sprintf(". Start the fresh server with -retentionPeriod=%dd or longer before querying", days)
	} else {
		warning += ". The oldest partition exceeds the maximum server retention"
	}
	r.Warnings = append(r.Warnings, warning)
}

type cancelReader struct {
	ctx context.Context
	r   io.Reader
}

func (r cancelReader) Read(buf []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(buf)
}

func copyChecked(ctx context.Context, w io.Writer, r io.Reader, n int64, expected string, buf []byte) (string, error) {
	h := sha256.New()
	if w == nil {
		w = h
	} else {
		w = io.MultiWriter(w, h)
	}
	count, err := io.CopyBuffer(w, cancelReader{ctx, r}, buf)
	if err != nil {
		return "", err
	}
	sum := hex.EncodeToString(h.Sum(nil))
	if n != count {
		return "", errors.New("file size changed or read was incomplete")
	}
	if expected != "" && expected != sum {
		return "", errors.New("SHA-256 mismatch")
	}
	return sum, nil
}
