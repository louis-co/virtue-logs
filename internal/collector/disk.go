package collector

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/sys/unix"
)

const (
	packetHeader  = 20
	maxPacketSize = 32 << 20
	maxPackets    = 32768
)

type packet struct {
	name  string
	claim *optionalClaim
	size  int64
	// Optional in-memory coalescing hints. Existing OVA1 files remain
	// compatible and recovered packets are sent immediately as-is.
	tenant  logdata.Tenant
	rawSize int
	readyAt time.Time
}

type block struct {
	index   int
	rows    int
	data    []byte
	rawSize int
}

func lockDir(dir string) (*os.File, bool, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, false, err
	}
	name := filepath.Join(dir, ".ovagent.lock")
	file, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	created := err == nil
	if os.IsExist(err) {
		file, err = os.OpenFile(name, os.O_RDWR|unix.O_NOFOLLOW, 0600)
	}
	if err != nil {
		return nil, false, err
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		file.Close()
		return nil, false, fmt.Errorf("agent state directory already locked: %w", err)
	}
	// Never infer first use from an empty packet list. Also mark the lock
	// under flock, so a racing opener cannot mistake a completed earlier
	// session for the first one simply because it originally created the file.
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, false, err
	}
	if info.Size() != 0 {
		created = false
	} else {
		if _, err = file.Write([]byte("ovagent\n")); err == nil {
			err = file.Sync()
		}
		if err != nil {
			file.Close()
			return nil, false, err
		}
	}
	return file, created, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func writeSync(name string, parts ...[]byte) error {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	for _, data := range parts {
		if _, err = f.Write(data); err != nil {
			return err
		}
	}
	return f.Sync()
}

// An entire sink write becomes visible atomically, including every shard or
// replica and every block split. Each destination removes only its own files.
func (q *Queue) publish(t logdata.Tenant, blocks []block, plans []overflowPlan) ([]packet, error) {
	tmp, err := os.MkdirTemp(q.dir, ".ovagent-pending-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmp)
	q.sequence++
	dest := filepath.Join(q.dir, fmt.Sprintf("batch-%020d", q.sequence))
	packets := make([]packet, len(blocks))
	for i, b := range blocks {
		// Up to 64 destinations times 32,768 packets per batch.
		base := fmt.Sprintf("%s-%07d.zst", q.targets[b.index].spoolID(), i)
		var h [packetHeader]byte
		copy(h[:], "OVA1")
		binary.BigEndian.PutUint32(h[4:], t.Account)
		binary.BigEndian.PutUint32(h[8:], t.Project)
		binary.BigEndian.PutUint32(h[12:], uint32(b.rows))
		check := crc32.Update(crc32.ChecksumIEEE(h[:16]), crc32.IEEETable, b.data)
		binary.BigEndian.PutUint32(h[16:], check)
		if err := writeSync(filepath.Join(tmp, base), h[:], b.data); err != nil {
			return nil, err
		}
		packets[i] = packet{name: filepath.Join(dest, base), size: int64(len(b.data) + packetHeader), tenant: t, rawSize: b.rawSize}
	}
	// Publish each optional cutoff in the same rename as the replacement.
	// Its lifetime is independent of all packet acknowledgements.
	for i := range plans {
		p := &plans[i]
		if len(p.victims) == 0 {
			continue
		}
		base := q.targets[i].spoolID() + ".evict"
		p.marker = filepath.Join(dest, base)
		if err := writeSync(filepath.Join(tmp, base), evictionRecord(dest, p.victims[len(p.victims)-1].name)); err != nil {
			return nil, err
		}
	}
	if err := syncDir(tmp); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, dest); err != nil {
		return nil, err
	}
	// After rename, expose the files to workers even if directory fsync
	// fails. The producer sees an error and may replay this batch.
	return packets, syncDir(q.dir)
}

func (p packet) load() (logdata.Tenant, uint64, []byte, error) {
	var tenant logdata.Tenant
	if p.size <= packetHeader || p.size > maxPacketSize {
		return tenant, 0, nil, errors.New("invalid queue packet size")
	}
	f, err := os.Open(p.name)
	if err != nil {
		return tenant, 0, nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, p.size+1))
	if err != nil {
		return tenant, 0, nil, err
	}
	if int64(len(data)) != p.size || string(data[:4]) != "OVA1" {
		return tenant, 0, nil, errors.New("invalid queue packet header")
	}
	check := crc32.Update(crc32.ChecksumIEEE(data[:16]), crc32.IEEETable, data[packetHeader:])
	if binary.BigEndian.Uint32(data[16:]) != check {
		return tenant, 0, nil, errors.New("corrupt queue packet")
	}
	tenant.Account = binary.BigEndian.Uint32(data[4:])
	tenant.Project = binary.BigEndian.Uint32(data[8:])
	return tenant, uint64(binary.BigEndian.Uint32(data[12:])), data[packetHeader:], nil
}

func removePacket(p packet) error {
	if err := os.Remove(p.name); err != nil && !os.IsNotExist(err) {
		return err
	}
	dir := filepath.Dir(p.name)
	// Multiple destinations can acknowledge files in this directory.
	// A nonempty directory is expected until the last worker finishes.
	if err := os.Remove(dir); err != nil && !os.IsNotExist(err) {
		if !errors.Is(err, unix.ENOTEMPTY) {
			return err
		}
		if err := syncDir(dir); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return syncDir(filepath.Dir(dir))
}

// Bind the cutoff to both its destination and its publishing batch. Only
// canonical local packet names are accepted, never paths supplied by the file.
func evictionRecord(dir, last string) []byte {
	body := fmt.Sprintf("OVE1 %s/%s", filepath.Base(filepath.Dir(last)), filepath.Base(last))
	return []byte(fmt.Sprintf("%s %08x\n", body, crc32.ChecksumIEEE([]byte(filepath.Base(dir)+"/"+body))))
}

func readEviction(dir, id string, seq uint64, entry os.DirEntry) (string, error) {
	invalid := errors.New("invalid optional queue eviction record")
	info, err := entry.Info()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || info.Size() > 256 {
		return "", invalid
	}
	data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
	if err != nil {
		return "", err
	}
	var batch uint64
	var index uint32
	if _, err := fmt.Sscanf(string(data), "OVE1 batch-%d/"+id+"-%d.zst", &batch, &index); err != nil || batch == 0 || batch >= seq || index >= 64*maxPackets {
		return "", invalid
	}
	last := filepath.Join(filepath.Dir(dir), fmt.Sprintf("batch-%020d", batch), fmt.Sprintf("%s-%07d.zst", id, index))
	if string(data) != string(evictionRecord(dir, last)) {
		return "", invalid
	}
	return last, nil
}

func (q *Queue) recover(syncRecovered func(string) error) error {
	targets := map[string]int{}
	plans := make([]overflowPlan, len(q.targets))
	var marked bool
	var latest string
	for i, t := range q.targets {
		targets[t.spoolID()] = i
	}
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return err
	}
	// ReadDir sorts lexically. Zero-padded sequence and block numbers
	// therefore preserve the original per-destination FIFO ordering.
	for _, entry := range entries {
		dir := filepath.Join(q.dir, entry.Name())
		if entry.IsDir() && strings.HasPrefix(entry.Name(), ".ovagent-pending-") {
			if err := os.RemoveAll(dir); err != nil {
				return err
			}
			continue
		}
		n, ok := strings.CutPrefix(entry.Name(), "batch-")
		if !ok {
			continue
		}
		seq, err := strconv.ParseUint(n, 10, 64)
		if err != nil || len(n) != 20 || !entry.IsDir() {
			return errors.New("invalid batch directory")
		}
		// Publication is serialized and a cleanup failure stops admission.
		if marked {
			return errors.New("unexpected batch after unfinished optional queue cleanup")
		}
		q.sequence = max(q.sequence, seq)
		files, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			if err := os.Remove(dir); err != nil {
				return err
			}
		} else {
			latest = dir
		}
		for _, f := range files {
			if id, ok := strings.CutSuffix(f.Name(), ".evict"); ok {
				i, known := targets[id]
				if !known || !q.targets[i].cfg.optional() {
					return errors.New("eviction record requires the original optional destination")
				}
				last, err := readEviction(dir, id, seq, f)
				if err != nil {
					return err
				}
				plans[i].marker = filepath.Join(dir, f.Name())
				plans[i].through = last
				marked = true
				continue
			}
			id, suffix, ok := strings.Cut(f.Name(), "-")
			if !ok || !strings.HasSuffix(suffix, ".zst") || !f.Type().IsRegular() {
				return errors.New("invalid queue entry")
			}
			i, known := targets[id]
			if !known {
				return errors.New("queued data belongs to a missing destination, restore the previous URL, tenant and overflow policy settings")
			}
			t := q.targets[i]
			info, err := f.Info()
			if err != nil {
				return err
			}
			limit := maxPackets
			if t.cfg.optional() {
				// Prior queue plus one committed replacement. Only a known
				// packet name may become eligible for automatic removal.
				number := strings.TrimSuffix(suffix, ".zst")
				if index, err := strconv.ParseUint(number, 10, 32); err != nil || len(number) != 7 || index >= 64*maxPackets || seq == 0 {
					return errors.New("invalid optional queue entry")
				}
				limit *= 2
			}
			if len(t.pending) >= limit || info.Size() <= packetHeader || info.Size() > maxPacketSize {
				return errors.New("invalid queue size")
			}
			t.pending = append(t.pending, packet{name: filepath.Join(dir, f.Name()), size: info.Size()})
			t.pendingBytes += info.Size()
		}
	}
	if marked {
		// A previous unlink may be visible but unsynced after a process
		// crash. Make those removals durable before clearing any cutoff.
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "batch-") {
				if err := syncRecovered(filepath.Join(q.dir, entry.Name())); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
	} else if latest != "" {
		// Only the last published batch can have an unfinished eviction.
		// The record may already have been unlinked, but that unlink
		// might still be volatile. Make it durable before a later batch
		// can be acknowledged, even if optional policies have changed.
		if err := syncRecovered(latest); err != nil {
			return err
		}
	}
	if q.sequence > 0 {
		// Also persist removals of any empty batch directories.
		if err := syncRecovered(q.dir); err != nil {
			return err
		}
	}
	return q.recoverOverflow(plans)
}
