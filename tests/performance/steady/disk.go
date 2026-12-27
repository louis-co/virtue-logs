package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// diskSnapshot captures regular file usage inside a server's storage directory.
// Categorized byte totals always sum to DataBytes.
type diskSnapshot struct {
	Files            int     `json:"files"`
	DataBytes        int64   `json:"data_bytes"`
	AllocatedBytes   int64   `json:"allocated_bytes"`
	OtherFiles       int     `json:"other_files"`
	OtherBytes       int64   `json:"other_bytes"`
	WALFiles         int     `json:"wal_files"`
	WALBytes         int64   `json:"wal_bytes"`
	TmpFiles         int     `json:"tmp_files"`
	TmpBytes         int64   `json:"tmp_bytes"`
	MetadataFiles    int     `json:"metadata_files"`
	MetadataBytes    int64   `json:"metadata_bytes"`
	BytesPerRow      float64 `json:"bytes_per_row,omitempty"`
	CompressionRatio float64 `json:"compression_ratio,omitempty"`
}

func (d *diskSnapshot) annotate(rows int, rawBytes int64) {
	if rows > 0 && d.DataBytes > 0 {
		d.BytesPerRow = round3(float64(d.DataBytes) / float64(rows))
	}
	if rawBytes > 0 && d.DataBytes > 0 {
		d.CompressionRatio = round5(float64(rawBytes) / float64(d.DataBytes))
	}
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }
func round5(v float64) float64 { return math.Round(v*100000) / 100000 }

func classifyStoreFile(rel string) string {
	slash := filepath.ToSlash(rel)
	base := filepath.Base(slash)
	ext := strings.ToLower(filepath.Ext(base))
	if ext == ".wal" {
		return "wal"
	}
	if strings.HasPrefix(base, ".building-") || strings.HasPrefix(base, ".writing-") || ext == ".tmp" || strings.HasPrefix(base, "tmp.") || strings.Contains("/"+slash, "/tmp/") {
		return "tmp"
	}
	if ext == ".lock" || ext == ".json" || base == "flock.lock" || base == "metadata.json" || base == "manifest.json" || base == "parts.json" || base == "format_version" {
		return "metadata"
	}
	return "other"
}

// snapshotDir walks dataDir and summarizes regular files. When allowTransient is
// true (used while a server is actively writing and compacting), disappearing
// files are skipped rather than failing the live sample.
func snapshotDir(dataDir string, allowTransient bool) (diskSnapshot, error) {
	var snap diskSnapshot
	err := filepath.WalkDir(dataDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if allowTransient && errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if allowTransient && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		size := info.Size()
		snap.Files++
		snap.DataBytes += size
		snap.AllocatedBytes += fileAllocatedBytes(info)
		rel, err := filepath.Rel(dataDir, path)
		if err != nil {
			rel = d.Name()
		}
		switch classifyStoreFile(rel) {
		case "wal":
			snap.WALFiles++
			snap.WALBytes += size
		case "tmp":
			snap.TmpFiles++
			snap.TmpBytes += size
		case "metadata":
			snap.MetadataFiles++
			snap.MetadataBytes += size
		default:
			snap.OtherFiles++
			snap.OtherBytes += size
		}
		return nil
	})
	if err != nil && allowTransient && errors.Is(err, os.ErrNotExist) {
		return snap, nil
	}
	return snap, err
}

func checkMinFreeSpace(path string, minBytes uint64, freeFn func(string) (uint64, error)) (uint64, error) {
	free, err := freeFn(path)
	if err != nil {
		return 0, fmt.Errorf("check free disk space: %w", err)
	}
	if free < minBytes {
		return free, fmt.Errorf("free disk space %.2f GiB is below guard threshold %.2f GiB",
			float64(free)/(1<<30), float64(minBytes)/(1<<30))
	}
	return free, nil
}

type liveDiskReport struct {
	Samples          int          `json:"samples"`
	PeakInflight     diskSnapshot `json:"peak_inflight"`
	PeakOther        int64        `json:"peak_inflight_other_bytes"`
	PeakWAL          int64        `json:"peak_inflight_wal_bytes"`
	PeakTmp          int64        `json:"peak_inflight_tmp_bytes"`
	MinFreeDiskBytes uint64       `json:"min_free_disk_bytes"`
	GuardTripped     bool         `json:"free_space_guard_tripped"`
}

// diskMonitor periodically samples store growth and enforces the live free-space
// guard. If free space drops below minFreeBytes, it cancels the arm context.
type diskMonitor struct {
	report   liveDiskReport
	guardErr error
	cancel   context.CancelFunc
	done     chan struct{}
}

func startDiskMonitor(parent context.Context, armCancel context.CancelFunc, watchDir, dataDir string, minFreeBytes uint64, interval time.Duration, freeFn func(string) (uint64, error)) *diskMonitor {
	ctx, stop := context.WithCancel(parent)
	m := &diskMonitor{
		cancel: stop,
		done:   make(chan struct{}),
		report: liveDiskReport{MinFreeDiskBytes: math.MaxUint64},
	}
	sampleOnce := func() bool {
		free, err := checkMinFreeSpace(watchDir, minFreeBytes, freeFn)
		if err == nil {
			var snap diskSnapshot
			snap, err = snapshotDir(dataDir, true)
			if err == nil {
				m.observe(snap)
			}
		} else {
			m.report.GuardTripped = true
		}
		m.report.Samples++
		m.report.MinFreeDiskBytes = min(m.report.MinFreeDiskBytes, free)
		if err != nil {
			m.guardErr = err
			armCancel()
			return false
		}
		return true
	}
	go func() {
		defer close(m.done)
		if !sampleOnce() {
			return
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !sampleOnce() {
					return
				}
			}
		}
	}()
	return m
}

// One sampler owns all counters until the done channel closes.
func (m *diskMonitor) observe(snap diskSnapshot) {
	if snap.DataBytes > m.report.PeakInflight.DataBytes ||
		(snap.DataBytes == m.report.PeakInflight.DataBytes && snap.Files > m.report.PeakInflight.Files) {
		m.report.PeakInflight = snap
	}
	m.report.PeakOther = max(m.report.PeakOther, snap.OtherBytes)
	m.report.PeakWAL = max(m.report.PeakWAL, snap.WALBytes)
	m.report.PeakTmp = max(m.report.PeakTmp, snap.TmpBytes)
}

func (m *diskMonitor) stop() (liveDiskReport, error) {
	m.cancel()
	<-m.done
	if m.report.MinFreeDiskBytes == math.MaxUint64 {
		m.report.MinFreeDiskBytes = 0
	}
	return m.report, m.guardErr
}
