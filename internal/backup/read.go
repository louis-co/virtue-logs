package backup

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

// The reader accepts only the exact sequence of regular-file headers
// emitted by this version. No archive-supplied path is passed to a general
// extractor. In particular, tar links and PAX path aliases cannot be applied.
type archiveReader struct {
	f         *os.File
	size, pos int64
	digest    hash.Hash
	buf       []byte
}

func (a *archiveReader) take(n int64) ([]byte, error) {
	if n < 0 || n > maxMetadata || n > a.size-a.pos {
		return nil, io.ErrUnexpectedEOF
	}
	raw := make([]byte, n)
	if _, err := a.f.ReadAt(raw, a.pos); err != nil {
		return nil, err
	}
	a.pos += n
	if a.digest != nil {
		_, _ = a.digest.Write(raw)
	}
	return raw, nil
}
func (a *archiveReader) zeros(n int64) error {
	if n == 0 {
		return nil
	}
	raw, err := a.take(n)
	if err != nil {
		return err
	}
	for _, v := range raw {
		if v != 0 {
			return errors.New("unexpected data in tar padding or end markers")
		}
	}
	return nil
}
func (a *archiveReader) expect(name string, n int64) (int64, error) {
	raw, err := a.take(tarBlock)
	if err != nil {
		return 0, err
	}
	if name == metadataName {
		h, err := tar.NewReader(bytes.NewReader(raw)).Next()
		if err != nil || h.Typeflag != tar.TypeReg || h.Name != metadataName || h.Size <= 0 || h.Size > maxMetadata {
			return 0, errors.New("missing or invalid backup metadata header")
		}
		n = h.Size
	}
	var want bytes.Buffer
	if err := tar.NewWriter(&want).WriteHeader(header(name, n)); err != nil {
		return 0, err
	}
	if n <= 0 || n > a.size-a.pos || !bytes.Equal(raw, want.Bytes()) {
		return 0, fmt.Errorf("unexpected tar header, path or file type for %s", name)
	}
	return n, nil
}

func (a *archiveReader) small(name string, n int64) ([]byte, error) {
	n, err := a.expect(name, n)
	if err != nil {
		return nil, err
	}
	data, err := a.take(n)
	if err != nil {
		return nil, err
	}
	return data, a.zeros(padding(n))
}
func (a *archiveReader) metadata(o Options) (manifest, Report, error) {
	var m manifest
	var r Report
	raw, err := a.small(metadataName, 0)
	if err != nil {
		return m, r, err
	}
	want := checksum(raw)
	got, err := a.small(checksumName, int64(len(want)))
	if err != nil || !bytes.Equal(want, got) {
		return m, r, errors.New("invalid archive manifest checksum")
	}
	if err := canonical(raw, &m); err != nil {
		return m, r, err
	}
	r, err = m.summary(o, len(raw))
	if err != nil {
		return m, r, err
	}
	if a.size != r.ArchiveBytes {
		return m, r, errors.New("truncated archive or unexpected trailing data")
	}
	return m, r, nil
}

func writeSmall(root *os.Root, name string, data []byte) error {
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	return errors.Join(err, f.Close())
}

func (a *archiveReader) part(ctx context.Context, day string, e entry, dst *os.Root, visit func(logdata.Tenant, int64)) (int64, error) {
	name := filePath(day, e.Name)
	if _, err := a.expect(name, e.Size); err != nil {
		return 0, err
	}
	src := io.NewSectionReader(a.f, a.pos, e.Size)
	a.pos += e.Size
	if a.digest == nil {
		return 0, a.zeros(padding(e.Size))
	}
	var sink io.Writer = a.digest
	var reader io.ReaderAt = src
	var f *os.File
	if dst != nil {
		var err error
		f, err = dst.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return 0, err
		}
		defer f.Close()
		sink = io.MultiWriter(a.digest, f)
		// Decode all columns from the staged copy before publication.
		reader = f
	}
	if _, err := copyChecked(ctx, sink, src, e.Size, e.Sum, a.buf); err != nil {
		return 0, err
	}
	if err := a.zeros(padding(e.Size)); err != nil {
		return 0, err
	}
	if f != nil {
		if err := f.Sync(); err != nil {
			return 0, err
		}
	}
	rows, err := store.VerifyPartTenants(ctx, reader, e.Size, day, visit)
	if err != nil {
		return 0, err
	}
	if f != nil {
		if err := f.Close(); err != nil {
			return 0, err
		}
	}
	return rows, nil
}

func (a *archiveReader) partition(ctx context.Context, p partition, dst *os.Root, visit func(logdata.Tenant, int64)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	metadata := p.Files[0]
	name := filePath(p.Day, metadata.Name)
	raw, err := a.small(name, metadata.Size)
	if err != nil {
		return err
	}
	if sumBytes(raw) != metadata.Sum {
		return errors.New("partition manifest checksum mismatch")
	}
	day, err := parseDay(raw)
	if err != nil {
		return err
	}
	if len(day.Parts) != len(p.Files)-1 {
		return errors.New("partition inventory length mismatch")
	}
	dir := "partitions/" + p.Day
	if dst != nil {
		if err := dst.Mkdir(dir, 0700); err != nil {
			return err
		}
		if err := writeSmall(dst, name, raw); err != nil {
			return err
		}
	}
	var rows int64
	for i, e := range p.Files[1:] {
		if err := ctx.Err(); err != nil {
			return err
		}
		if day.Parts[i] != e.Name {
			return errors.New("partition inventory differs from storage manifest")
		}
		n, err := a.part(ctx, p.Day, e, dst, visit)
		if err != nil {
			return fmt.Errorf("%s: %w", e.Name, err)
		}
		rows += n
	}
	if a.digest != nil && rows != p.Rows {
		return errors.New("verified row count differs from archive manifest")
	}
	if dst != nil {
		return syncDirectory(dst, dir)
	}
	return nil
}

// List validates the inventory, structure and day manifests. It skips
// immutable part payloads so operators can inspect large archives quickly.
func List(ctx context.Context, o Options) (Report, error) {
	if o.ExpectedSHA256 != "" {
		return Report{}, errors.New("use verify to check an archive digest")
	}
	return readArchive(ctx, o, "", false)
}
func Verify(ctx context.Context, o Options) (Report, error) { return readArchive(ctx, o, "", true) }
func Restore(ctx context.Context, o Options, dir string) (Report, error) {
	if dir == "" {
		return Report{}, errors.New("missing fresh restore directory")
	}
	return readArchive(ctx, o, dir, true)
}

func readArchive(ctx context.Context, o Options, dest string, full bool) (Report, error) {
	var report Report
	if err := o.validate(); err != nil {
		return report, err
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	f, n, err := openArchive(o.Archive)
	if err != nil {
		return report, err
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return report, err
	}
	a := archiveReader{f: f, size: n}
	if full {
		a.digest = sha256.New()
		a.buf = make([]byte, 256<<10)
	}
	m, report, err := a.metadata(o)
	if err != nil {
		return report, err
	}
	var targetDir *target
	var staged *os.Root
	if dest != "" {
		targetDir, err = newTarget(dest)
		if err != nil {
			return report, err
		}
		defer targetDir.close()
		if !o.DryRun {
			if linkArchives {
				return report, fmt.Errorf("atomic directory restore requires Linux or macOS: %w", errors.ErrUnsupported)
			}
			staged, err = targetDir.createTree()
			if err != nil {
				return report, err
			}
			defer staged.Close()
			if err := staged.Mkdir("partitions", 0700); err != nil {
				return report, err
			}
		}
	}
	var inventory tenantInventory
	for _, p := range m.Partitions {
		var dst *os.Root
		var visit func(logdata.Tenant, int64)
		if strings.HasPrefix(p.Day, o.Prefix) {
			dst = staged
			if full {
				visit = inventory.nextDay()
			}
		}
		if err := a.partition(ctx, p, dst, visit); err != nil {
			return report, fmt.Errorf("partition %s: %w", p.Day, err)
		}
	}
	if err := a.zeros(2 * tarBlock); err != nil {
		return report, err
	}
	after, err := f.Stat()
	if err != nil || after.Size() != a.pos || !after.ModTime().Equal(before.ModTime()) {
		return report, errors.New("archive changed while reading")
	}
	if full {
		report.SHA256 = hex.EncodeToString(a.digest.Sum(nil))
		if o.ExpectedSHA256 != "" && report.SHA256 != o.ExpectedSHA256 {
			return report, errors.New("archive SHA-256 differs from expected digest")
		}
		report.Verified = true
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	if staged != nil {
		// Publish the guard in the same durable rename as the data, even
		// when today's planned retention would keep every selected day.
		if err := writeSmall(staged, store.RestoreMarker, nil); err != nil {
			return report, err
		}
		if err := syncDirectory(staged, "partitions"); err != nil {
			return report, err
		}
		if err := syncDirectory(staged, "."); err != nil {
			return report, err
		}
		if err := staged.Close(); err != nil {
			return report, err
		}
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if err := targetDir.publish(); err != nil {
			return report, err
		}
	}
	if full {
		inventory.report(&report)
	}
	return report, nil
}
