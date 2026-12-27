package backup

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

func header(name string, size int64) *tar.Header {
	// Short, fixed paths need no PAX extensions. GNU size fields also fit
	// compacted parts larger than the 8 GiB classic octal limit.
	return &tar.Header{Typeflag: tar.TypeReg, Format: tar.FormatGNU, Name: name, Size: size, Mode: 0600, ModTime: time.Unix(0, 0).UTC()}
}
func filePath(day, name string) string { return "partitions/" + day + "/" + name }

func Create(ctx context.Context, c CreateOptions) (Report, error) {
	var r Report
	if err := c.Options.validate(); err != nil {
		return r, err
	}
	if c.ExpectedSHA256 != "" {
		return r, errors.New("cannot set an expected digest on create")
	}
	if (c.Source == nil) == (len(c.Snapshots) == 0) {
		return r, errors.New("choose either a local server or explicit snapshot directories")
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	target, err := newTarget(c.Archive)
	if err != nil {
		return r, err
	}
	defer target.close()
	paths := c.Snapshots
	if c.Source != nil {
		paths, err = c.Source.request(ctx, c.Prefix, c.DryRun)
		if err != nil {
			return r, err
		}
		if c.DryRun {
			if len(paths) == 0 {
				return r, errors.New("no matching partitions")
			}
			r.DryRun = true
			r.Version = version
			for _, d := range paths {
				r.Partitions = append(r.Partitions, Summary{Day: d})
			}
			r.Warnings = append(r.Warnings, "Live plan only. No snapshots created. Counts and byte sizes are unknown until the server seals the selected days.")
			r.retentionWarning(c.Retention, time.Now().UTC())
			return r, nil
		}
	}
	selected, err := sources(paths, c.Prefix)
	if err != nil {
		return r, err
	}
	m := manifest{Format: formatName, Version: version, Created: time.Now().UTC()}
	buf := make([]byte, 256<<10)
	files := 0
	for _, day := range slices.Sorted(maps.Keys(selected)) {
		dir := selected[day]
		if target.dir.Name() == dir || strings.HasPrefix(target.dir.Name(), dir+"/") {
			return r, errors.New("archive target is inside a source snapshot")
		}
		p, err := inspect(ctx, day, dir, buf)
		if err != nil {
			return r, fmt.Errorf("inspect partition %s: %w", day, err)
		}
		files += len(p.Files)
		if files > maxFiles {
			return r, errors.New("too many archive entries")
		}
		m.Partitions = append(m.Partitions, p)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		return r, err
	}
	r, err = m.summary(c.Options, len(raw))
	if err != nil {
		return r, err
	}
	if c.DryRun {
		r.Verified = true
		return r, nil
	}
	f, err := target.createFile()
	if err != nil {
		return r, err
	}
	defer f.Close()
	digest := sha256.New()
	w := tar.NewWriter(io.MultiWriter(f, digest))
	for _, v := range []struct {
		name string
		raw  []byte
	}{{metadataName, raw}, {checksumName, checksum(raw)}} {
		if err := w.WriteHeader(header(v.name, int64(len(v.raw)))); err != nil {
			return r, err
		}
		if _, err := w.Write(v.raw); err != nil {
			return r, err
		}
	}
	for _, p := range m.Partitions {
		if err := writePartition(ctx, w, selected[p.Day], p, buf); err != nil {
			return r, fmt.Errorf("write partition %s: %w", p.Day, err)
		}
	}
	if err := w.Close(); err != nil {
		return r, err
	}
	if n, err := f.Seek(0, io.SeekCurrent); err != nil || n != r.ArchiveBytes {
		return r, errors.New("unexpected archive size")
	}
	if err := f.Sync(); err != nil {
		return r, err
	}
	if err := f.Close(); err != nil {
		return r, err
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	if err := target.publish(); err != nil {
		return r, err
	}
	r.Verified = true
	r.SHA256 = hex.EncodeToString(digest.Sum(nil))
	return r, nil
}
func writePartition(ctx context.Context, w *tar.Writer, path string, p partition, buf []byte) error {
	dir, err := openDir(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	for _, e := range p.Files {
		if err := w.WriteHeader(header(filePath(p.Day, e.Name), e.Size)); err != nil {
			return err
		}
		f, size, err := openRegular(dir, e.Name)
		if err != nil {
			return err
		}
		if size != e.Size {
			f.Close()
			return errors.New("source changed while building archive")
		}
		_, err = copyChecked(ctx, w, f, e.Size, e.Sum, buf)
		f.Close()
		if err != nil {
			return fmt.Errorf("copy %s: %w", filepath.Base(e.Name), err)
		}
	}
	return nil
}
