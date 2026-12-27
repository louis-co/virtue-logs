package collector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"golang.org/x/sys/unix"
)

type FileRule struct {
	Glob, ExcludeGlob string
	Tenant            logdata.Tenant
	ExtraFields       map[string]string
}
type FileConfig struct {
	Rules                                                     []FileRule
	CheckpointsPath                                           string
	FileField, HostnameField, Hostname                        string
	Options                                                   ingest.Options
	RefreshInterval, PollInterval, RotationWait, FlushTimeout time.Duration
	MaxFiles, MaxLineBytes                                    int
	StartAtEnd, SkipExisting                                  bool
	MultilinePattern                                          string
	MultilineMaxLines, MultilineMaxBytes                      int
	Pod                                                       *PodConfig
	// Relay is the forwarding queue used as the ingestion sink, if any.
	// Check each outbound event before a batch can include it.
	Relay *Queue
	// StatusChange is called by Run on a pause, cause change or recovery.
	// An empty hint signals recovery. It never receives the underlying error.
	StatusChange func(source, hint string)
}

func DefaultFileConfig() FileConfig {
	return FileConfig{FileField: "file", HostnameField: "hostname", MaxFiles: 1024,
		RefreshInterval: 10 * time.Second, PollInterval: 250 * time.Millisecond,
		RotationWait: time.Minute, FlushTimeout: time.Second, MultilineMaxLines: 256}
}

type compiledRule struct {
	FileRule
	include, exclude []glob
}

var errFileLimit = errors.New("open file limit reached")

type source struct {
	file     *os.File
	dockerID string
	rule     int
	metadata map[string]string
	fileVersion
	lastChange, missingSince time.Time
}

type fileStats struct {
	Open, Lines, Skipped, Splits, Rotations, Truncations, Failures atomic.Uint64
	Quarantined                                                    atomic.Uint64
	WatchRestarts, WatchFailures                                   atomic.Uint64
	paused                                                         atomic.Pointer[pauseReason]
}

// Files owns its checkpoint lock and descriptors. Calls to Poll and Shutdown
// are serialized. Run provides a polling loop for normal operation.
type Files struct {
	cfg                    FileConfig
	server                 *ingest.Server
	protocol               string
	decode                 decodeOptions
	catalog                *podCatalog
	rules                  []compiledRule
	lock                   *os.File
	mu                     sync.Mutex
	active                 map[string]*source
	state                  map[string]checkpoint
	lastOrder              uint64
	retired                map[string]fileVersion
	dirty, closed, limited bool
	initial                bool // skipExisting with no completed discovery
	waitingRoom            int  // remaining creation-time checkpoints in this discovery pass
	discoveryFailure       *pauseReason
	badRoot                bool // one or more file patterns cannot be walked
	stats                  fileStats
}

func NewFiles(cfg FileConfig, server *ingest.Server) (*Files, error) {
	if server == nil || server.Write == nil {
		return nil, errors.New("file collection requires an ingestion sink")
	}
	if cfg.PollInterval <= 0 || cfg.RefreshInterval <= 0 || cfg.RotationWait < 0 || cfg.FlushTimeout <= 0 {
		return nil, errors.New("invalid collection interval")
	}
	if cfg.MaxFiles < 1 || cfg.MaxFiles > 65536 {
		return nil, errors.New("file limit must be between 1 and 65536")
	}
	if cfg.SkipExisting && cfg.StartAtEnd {
		return nil, errors.New("skipExisting conflicts with startAtEnd")
	}
	if cfg.MaxLineBytes == 0 {
		cfg.MaxLineBytes = server.LineLimit()
	}
	if cfg.MultilineMaxBytes == 0 {
		cfg.MultilineMaxBytes = cfg.MaxLineBytes
	}
	if cfg.MaxLineBytes < 1 || cfg.MaxLineBytes > 2<<20 || cfg.MultilineMaxBytes < 1 || cfg.MultilineMaxBytes > 2<<20 || cfg.MultilineMaxLines < 1 || cfg.MultilineMaxLines > 512 {
		return nil, errors.New("line and multiline sizes must be 1 byte to 2 MiB, with 1 to 512 lines")
	}
	if cfg.Options.MsgFields == nil {
		cfg.Options.MsgFields = []string{"message", "msg", "log"}
	}
	if cfg.Options.TimeFields == nil {
		cfg.Options.TimeFields = []string{"time", "timestamp", "ts"}
	}
	if cfg.Hostname == "" {
		host, err := os.Hostname()
		if err != nil {
			return nil, err
		}
		cfg.Hostname = host
	}
	f := &Files{server: server, protocol: "file", active: map[string]*source{}, retired: map[string]fileVersion{}}
	f.decode = decodeOptions{maxLine: cfg.MaxLineBytes, maxLines: cfg.MultilineMaxLines, maxBytes: cfg.MultilineMaxBytes, pod: cfg.Pod != nil}
	if cfg.MultilinePattern != "" {
		if len(cfg.MultilinePattern) > 16384 {
			return nil, errors.New("multiline pattern too long")
		}
		r, err := regexp.Compile(cfg.MultilinePattern)
		if err != nil {
			return nil, fmt.Errorf("multiline start pattern: %w", err)
		}
		f.decode.start = r
	}
	if cfg.Pod != nil {
		if len(cfg.Rules) > 1 {
			return nil, errors.New("only one pod root can be configured")
		}
		catalog, err := newPodCatalog(*cfg.Pod)
		if err != nil {
			return nil, err
		}
		f.catalog = catalog
		f.protocol = "kubernetes"
		if cfg.Options.StreamFields == nil {
			cfg.Options.StreamFields = podStreamFields
		}
		var rule FileRule
		if len(cfg.Rules) > 0 {
			rule = cfg.Rules[0]
		}
		rule.Glob = filepath.Join(catalog.cfg.Root, "*", "*", "*.log")
		cfg.Rules = []FileRule{rule}
	} else if cfg.Options.StreamFields == nil {
		cfg.Options.StreamFields = []string{cfg.FileField, cfg.HostnameField}
	}
	if len(cfg.Rules) == 0 {
		return nil, errors.New("no file collection rules")
	}
	for _, rule := range cfg.Rules {
		include, err := compileGlob(rule.Glob)
		if err != nil {
			return nil, err
		}
		var exclude []glob
		if rule.ExcludeGlob != "" {
			exclude, err = compileGlob(rule.ExcludeGlob)
			if err != nil {
				return nil, err
			}
		}
		f.rules = append(f.rules, compiledRule{rule, include, exclude})
	}
	if cfg.CheckpointsPath == "" {
		return nil, errors.New("file checkpoint path required")
	}
	path, err := filepath.Abs(cfg.CheckpointsPath)
	if err != nil {
		return nil, err
	}
	cfg.CheckpointsPath = path
	f.cfg = cfg
	f.lock, err = lockCheckpoints(path)
	if err != nil {
		return nil, err
	}
	f.state, err = loadCheckpoints(path)
	if err != nil {
		f.lock.Close()
		return nil, err
	}
	if f.state == nil {
		f.state = make(map[string]checkpoint)
		f.initial = cfg.SkipExisting
	}
	for _, cp := range f.state {
		f.lastOrder = max(f.lastOrder, cp.Order)
	}
	return f, nil
}

func (f *Files) metadata(path string) (map[string]string, bool) {
	if f.catalog != nil {
		return f.catalog.fields(path)
	}
	values := map[string]string{}
	if f.cfg.FileField != "" {
		values[f.cfg.FileField] = path
	}
	if f.cfg.HostnameField != "" {
		values[f.cfg.HostnameField] = f.cfg.Hostname
	}
	return values, true
}
func (f *Files) match(path string) int {
	for i, r := range f.rules {
		if matches(r.include, path) && !matches(r.exclude, path) {
			return i
		}
	}
	return -1
}

// attach takes ownership of a pre-opened Docker log, if supplied. A pod link
// must never be opened again by name, even after a successful validation.
func (f *Files) attach(path, logical, id string, rule int, meta map[string]string, now time.Time, file *os.File) error {
	defer func() {
		if file != nil {
			file.Close()
		}
	}()
	var dockerID string
	if file != nil {
		dockerID = meta["kubernetes.container_id"]
	}
	// An inode presented under a different pod must not keep the old
	// pod's metadata or authorization alive.
	if sf := f.active[id]; sf != nil && (sf.dockerID != dockerID || dockerID != "" && f.state[id].Path != logical) {
		f.detach(id)
	}
	if sf := f.active[id]; sf != nil {
		// An explicit handoff changes the rule for unread data. Keep
		// its acknowledged offset under the new name across restarts.
		if cp := f.state[id]; f.catalog == nil && cp.Path != logical {
			cp.Path = logical
			f.state[id] = cp
			f.dirty = true
		}
		sf.rule, sf.metadata = rule, meta
		if path == logical {
			sf.missingSince = time.Time{}
		} else if sf.missingSince.IsZero() {
			sf.missingSince = now
			f.stats.Rotations.Add(1)
		}
		return nil
	}
	if len(f.active) >= f.cfg.MaxFiles {
		return errFileLimit
	}
	if file == nil {
		// Do not follow a newly substituted symlink or block opening a FIFO.
		var err error
		file, err = f.openRegularLog(path)
		if err != nil {
			if !f.initial && os.IsNotExist(err) {
				return nil
			}
			return err
		}
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	current, err := fileID(info)
	if err != nil || current != id || !info.Mode().IsRegular() {
		if f.initial {
			return logAccess
		}
		return err
	}
	var birth int64
	if f.cfg.SkipExisting {
		birth = fileBirth(path, file, info)
	}
	cp, known := f.state[id]
	reused := birth != 0 && cp.Birth != 0 && birth != cp.Birth
	if known && (path != logical || f.catalog == nil && cp.Path != logical) {
		// An inode can be reused after a restart. Require a matching
		// fingerprint or, for a waiting file, the same creation time.
		var valid bool
		if end, want := cp.identity(); !reused && end > 0 && end <= info.Size() {
			got, err := fingerprint(file, end)
			if err != nil {
				return err
			}
			valid = got == want
		} else if !reused && cp.WaitingBirth > 0 && f.catalog == nil {
			valid = cp.WaitingBirth == fileBirth(path, file, info)
		} else if end == 0 && f.catalog == nil {
			// An initially empty file may get its first writes while
			// offline. Only recover a rename with a verified birth time.
			valid = birth != 0 && cp.Birth == birth
		}
		if valid && path != logical && cp.Offset == info.Size() {
			// A broad glob may still match an already drained rotation.
			f.retired[id] = versionOf(info)
			return nil
		}
		if valid && cp.Path != logical {
			cp.Path = logical
			f.state[id] = cp
			f.dirty = true
		}
		if !valid {
			var ok bool
			// A stale inode may be a new file admitted by another rule.
			// Never give it the previous file's tenant or fields.
			rule = f.match(path)
			if rule < 0 {
				return nil
			}
			logical = path
			meta, ok = f.metadata(path)
			if !ok {
				return nil
			}
		}
	}
	if reused || !known || cp.Path != logical {
		f.lastOrder++
		cp := checkpoint{Path: logical, Updated: now.UnixNano(), Order: f.lastOrder, Birth: birth}
		if f.cfg.StartAtEnd || f.initial {
			cp.Offset = info.Size()
			cp.Anchor, err = fingerprint(file, cp.Offset)
			if err != nil {
				return err
			}
		}
		f.state[id] = cp
		f.dirty = true
	} else if birth != 0 && cp.Birth == 0 {
		cp.Birth = birth
		f.state[id] = cp
		f.dirty = true
	}
	sf := &source{file: file, dockerID: dockerID, rule: rule, metadata: meta, fileVersion: versionOf(info), lastChange: now}
	if path != logical {
		sf.missingSince = now
	}
	delete(f.retired, id)
	f.active[id] = sf
	file = nil
	return nil
}

const logFileFlags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK

func (f *Files) openRegularLog(path string) (*os.File, error) {
	parent, name := unix.AT_FDCWD, path
	if f.catalog != nil && f.catalog.cfg.DockerRoot != "" {
		// Also guard regular files and checkpoint recovery against a
		// directory replaced by a symlink after the discovery walk.
		dir, err := openLogDir(filepath.Dir(path))
		if err != nil {
			return nil, err
		}
		defer dir.Close()
		parent, name = int(dir.Fd()), filepath.Base(path)
	}
	fd, err := unix.Openat(parent, name, logFileFlags, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func (f *Files) detach(id string) {
	_ = f.active[id].file.Close()
	delete(f.active, id)
}

func (f *Files) discover(ctx context.Context, now time.Time) error {
	f.limited = false
	f.badRoot = false
	var badPatterns []glob
	f.waitingRoom = maxWaitingFiles
	for _, cp := range f.state {
		if cp.WaitingBirth > 0 {
			f.waitingRoom--
		}
	}
	if f.catalog != nil {
		if err := f.catalog.refresh(ctx); err != nil {
			return podDiscovery
		}
	}
	var docker *os.File
	var links map[string]string
	if f.catalog != nil && f.catalog.cfg.DockerRoot != "" {
		var err error
		docker, err = openLogDir(f.catalog.cfg.DockerRoot)
		if err != nil {
			return logAccess
		}
		defer docker.Close()
		links = make(map[string]string)
	}
	current := map[string]bool{}
	// Only regular files seen at their current name may yield a slot to
	// a recovered rotation. Docker links always use their validated handle.
	regular := map[string]string{}
	var pending []rotationCandidate
	attach := func(path, logical, id string, rule int, meta map[string]string, info os.FileInfo, file *os.File) error {
		if file == nil && path != logical && f.active[id] == nil {
			// An empty, closed rotation has nothing to drain and no
			// content to verify. Reconsider it if it grows.
			if info.Size() == 0 {
				return nil
			}
			if v, ok := f.retired[id]; ok && v == versionOf(info) {
				return nil
			}
			pending = append(pending, rotationCandidate{path, id, rule, meta})
			return nil
		}
		err := f.attach(path, logical, id, rule, meta, now, file)
		if err == nil && path == logical && file == nil && f.active[id] != nil {
			regular[path] = id
		}
		return err
	}
	for i, rule := range f.rules {
		for _, g := range rule.include {
			err := f.walk(ctx, g, docker != nil, func(path string) error {
				if path == f.cfg.CheckpointsPath || path == f.cfg.CheckpointsPath+".lock" || matches(rule.exclude, path) {
					return nil
				}
				info, err := os.Lstat(path)
				if err != nil {
					if !f.initial && os.IsNotExist(err) {
						return nil
					}
					return err
				}
				var file *os.File
				var meta map[string]string
				if docker != nil && info.Mode()&os.ModeSymlink != 0 {
					links[path] = ""
					var ok bool
					meta, ok = f.metadata(path)
					if !ok {
						return nil
					}
					file, info, err = f.openDockerLog(docker, path, meta)
					if err != nil || file == nil {
						return err
					}
					links[path] = meta["kubernetes.container_id"]
				} else if !info.Mode().IsRegular() {
					return nil
				}
				id, err := fileID(info)
				if err != nil || current[id] {
					if file != nil {
						file.Close()
					}
					return err
				}
				logical := path
				owner := i
				if file == nil {
					// A newly matched pod restart path must be authorized
					// on its own, even if it reused a former container's inode.
					newPodPath := f.cfg.SkipExisting && f.catalog != nil && f.active[id] == nil
					if prev, ok := f.state[id]; docker == nil && ok && prev.Path != path && !newPodPath {
						original := f.match(prev.Path)
						if original >= 0 && f.catalog == nil {
							// If both names exist, let the walk reach the
							// established name instead of adopting an alias.
							same, err := sameRegularFile(prev.Path, info)
							if err != nil || same {
								return err
							}
						}
						// Only the original rule can exclude its own
						// rotation. A sibling's include/exclude patterns
						// must not move the file into a different tenant.
						if original >= 0 && !matches(f.rules[original].exclude, path) &&
							(f.catalog == nil || matches(rule.include, prev.Path) && !matches(rule.exclude, prev.Path)) {
							logical, owner = prev.Path, original
						}
					}
					var ok bool
					meta, ok = f.metadata(logical)
					if !ok {
						return nil
					}
				}
				err = attach(path, logical, id, owner, meta, info, file)
				if errors.Is(err, errFileLimit) {
					if f.initial {
						return err
					}
					// Continue to mark rotations on existing handles. A
					// full pool must still be able to retire old files.
					if file == nil && path == logical && f.catalog == nil {
						f.noteWaiting(id, path, info, nil, now)
					}
					if f.state[id].Path == path {
						current[id] = true
					}
					f.limited = true
					return nil
				}
				current[id] = true
				return err
			})
			if err == errGlobRoot && !f.initial && f.catalog == nil {
				// Continue to collect independent patterns. Do not clear
				// readiness before the next complete discovery.
				f.badRoot = true
				badPatterns = append(badPatterns, g)
				continue
			}
			if err != nil {
				return err
			}
		}
	}
	// Recover an inode renamed outside its glob while the process was down.
	// Search only the original directory and never read compressed rotations.
	missing := map[string]map[string]int{}
	for id, cp := range f.state {
		if current[id] {
			continue
		}
		i := f.match(cp.Path)
		meta, allowed := f.metadata(cp.Path)
		if sf := f.active[id]; sf != nil {
			if i < 0 || !allowed || sf.dockerID != "" && links[cp.Path] != sf.dockerID {
				f.detach(id)
				continue
			}
			if sf.dockerID != "" {
				meta["kubernetes.container_id"] = sf.dockerID
				sf.metadata = meta
			}
			if sf.missingSince.IsZero() {
				sf.missingSince = now
				f.stats.Rotations.Add(1)
			}
			continue
		}
		if now.Sub(time.Unix(0, cp.Updated)) > 7*24*time.Hour {
			delete(f.state, id)
			delete(f.retired, id)
			f.dirty = true
			continue
		}
		// Never use a rejected or dangling link as permission to search
		// the pod directory for a relocated Docker checkpoint.
		if _, link := links[cp.Path]; i < 0 || !allowed || link || matches(badPatterns, cp.Path) {
			continue
		}
		dir := filepath.Dir(cp.Path)
		if missing[dir] == nil {
			missing[dir] = map[string]int{}
		}
		missing[dir][id] = i
	}
	for dir, wanted := range missing {
		entries, err := os.ReadDir(dir)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !entry.Type().IsRegular() || compressed(entry.Name()) || strings.HasPrefix(entry.Name(), ".") {
				continue
			}
			info, err := entry.Info()
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return err
			}
			id, err := fileID(info)
			if err != nil {
				return err
			}
			i, ok := wanted[id]
			if !ok {
				continue
			}
			cp := f.state[id]
			path := filepath.Join(dir, entry.Name())
			end, _ := cp.identity()
			hasBirth := cp.WaitingBirth != 0 || f.cfg.SkipExisting && f.catalog == nil && cp.Birth != 0
			if info.Size() <= cp.Offset || end == 0 && !hasBirth || info.Size() < end || matches(f.rules[i].exclude, path) || path == f.cfg.CheckpointsPath || path == f.cfg.CheckpointsPath+".lock" {
				continue
			}
			meta, ok := f.metadata(cp.Path)
			if ok {
				delete(wanted, id)
				if err := attach(path, cp.Path, id, i, meta, info, nil); err != nil {
					return err
				}
			}
		}
	}
	return f.recoverRotations(ctx, pending, regular, now)
}

func (f *Files) read(ctx context.Context, id string, sf *source, now time.Time, flush bool) (bool, error) {
	cp := f.state[id]
	info, err := sf.file.Stat()
	if err != nil {
		return false, err
	}
	size := info.Size()
	if v := versionOf(info); v != sf.fileVersion {
		sf.lastChange = now
		sf.fileVersion = v
	}
	reset := cp.Offset > size
	if !reset && cp.Offset > 0 {
		anchor, err := fingerprint(sf.file, cp.Offset)
		if err != nil {
			return false, err
		}
		reset = anchor != cp.Anchor
	}
	if reset {
		cp = checkpoint{Path: cp.Path, Updated: now.UnixNano(), Order: cp.Order, Birth: cp.Birth}
		f.state[id] = cp
		f.dirty = true
		f.stats.Truncations.Add(1)
	}
	if cp.Offset >= size {
		f.retireIfIdle(id, sf, now, nil)
		return false, nil
	}
	// One source cannot consume all the memory or starve other open files.
	window := int64(max(1<<20, f.decode.maxLine+f.decode.maxBytes+65536))
	n := min(size-cp.Offset, window)
	// Include the anchor in the read, so the next checkpoint is computed
	// from exactly the bytes sent, even if a copy-truncate races this read.
	prefix := min(cp.Offset, int64(anchorSize))
	buf := make([]byte, prefix+n)
	if _, err := sf.file.ReadAt(buf, cp.Offset-prefix); err != nil {
		return false, err
	}
	if anchorFor(buf[:prefix]) != cp.Anchor {
		return false, errors.New("input changed while reading")
	}
	// A truncate or the first write to an empty file may have happened
	// since discovery. Keep a verifiable identity even if this read stalls.
	if cp.Offset == 0 && sf.dockerID == "" {
		f.rememberPrefix(id, &cp, buf[:min(len(buf), anchorSize)], now)
	}
	idle := now.Sub(sf.lastChange) >= f.cfg.FlushTimeout
	events, consumed, discarding := f.decode.decode(buf[prefix:], flush || idle, size-cp.Offset > n, cp.SkipLong)
	if consumed == 0 {
		f.retireIfIdle(id, sf, now, buf[prefix:])
		return false, nil
	}
	replayed := cp.replayCount(buf[prefix:], events)
	cp.Updated = now.UnixNano()
	rule := f.rules[sf.rule]
	opts := f.cfg.Options
	// Frame.record has already applied the timestamp precedence and the
	// one-nanosecond tie break. Do not reparse a lower-priority timestamp.
	opts.TimeFields = nil
	if len(rule.ExtraFields) > 0 {
		opts.ExtraFields = maps.Clone(opts.ExtraFields)
		if opts.ExtraFields == nil {
			opts.ExtraFields = map[string]string{}
		}
		maps.Copy(opts.ExtraFields, rule.ExtraFields)
	}
	batch := f.server.NewBatch(ctx, f.protocol, rule.Tenant, opts)
	var check func(logdata.Tenant, logdata.Row) error
	if f.cfg.Relay != nil {
		check = f.cfg.Relay.checkFileRow
	}
	// Batch.Add can flush before the end of this window. Publish each
	// successful boundary locally, even when a later write is refused.
	// scan saves the latest one to disk on both success and failure.
	committed, skipped, held := replayed, 0, 0
	commit := func(count, end int, discard bool) {
		next := cp
		next.advance(buf, prefix, events[:count], end, discard)
		f.state[id] = next
		f.dirty = true
		f.stats.Lines.Add(uint64(count - committed - skipped - held))
		f.stats.Skipped.Add(uint64(skipped))
		f.stats.Quarantined.Add(uint64(held))
		// A later refusal can leave the rest of the decoded window for retry.
		if f.decode.start != nil {
			for _, event := range events[committed:count] {
				if event.split {
					f.stats.Splits.Add(1)
				}
			}
		}
		committed, skipped, held = count, 0, 0
	}
	for i := replayed; i < len(events); i++ {
		e := events[i]
		if e.invalid {
			skipped++
			batch.Skip(nil)
			continue
		}
		before := batch.Accepted()
		next := cp
		err := batch.AddChecked(e.record(&next, f.cfg.Options, sf.metadata, now), check)
		if batch.WriteError() != nil {
			return false, err
		}
		if rejected, ok := err.(*fileRefusal); ok {
			// Do not strand earlier valid rows behind an oversized one.
			// Their timestamp tie-break state must exclude this event.
			if err := batch.Flush(); err != nil {
				return false, err
			}
			if i > committed {
				commit(i, events[i-1].end, false)
			}
			if err := f.cfg.Relay.holdFile(ctx, rejected); err != nil {
				return false, err
			}
			cp = next
			held++
			commit(i+1, e.end, false)
			continue
		}
		cp = next
		if err != nil {
			batch.Skip(err)
			skipped++
		} else if batch.Accepted() != before {
			commit(i+1, e.end, false)
		}
	}
	if err := batch.Flush(); err != nil {
		return false, err
	}
	commit(len(events), consumed, discarding)
	if f.retireIfIdle(id, sf, now, buf[prefix+int64(consumed):]) {
		return false, nil
	}
	return f.state[id].Offset < size && (n == window || len(events) >= 511), nil
}

func (f *Files) save() error {
	if !f.dirty {
		return nil
	}
	if err := saveCheckpoints(f.cfg.CheckpointsPath, f.state); err != nil {
		return errors.Join(positions, err)
	}
	f.dirty = false
	return nil
}

func (f *Files) scan(ctx context.Context, discover, flush bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return false, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := f.save(); err != nil {
		return false, err
	}
	now := f.server.Clock()
	var first error
	if discover {
		first = f.discover(ctx, now)
		if f.initial {
			// No previous state exists. Publish the whole snapshot, even
			// when empty, before any reads. A partial scan must leave
			// nothing for a poll, shutdown or restart to commit.
			if first == nil {
				first = ctx.Err()
			}
			f.discoveryFailure = pauseFor(first)
			if first != nil {
				for id := range f.active {
					f.detach(id)
				}
				clear(f.state)
				f.lastOrder, f.dirty = 0, false
				return false, first
			}
			f.initial, f.dirty = false, true
			if err := f.save(); err != nil {
				// Retry these exact offsets before accepting later writes.
				return false, err
			}
		} else if f.catalog != nil {
			// Preserve a safe reason until a full refresh succeeds. Never
			// resume reading using a stale metadata or exclusion snapshot.
			f.discoveryFailure = pauseFor(first)
		}
	}
	if f.discoveryFailure != nil {
		return false, f.discoveryFailure
	}
	// A replacement can rotate again before an older tail drains. Gather
	// identities even for handles we won't reach if the queue is full.
	if discover || flush {
		for id, sf := range f.active {
			if err := f.refreshCheckpoint(id, sf, now, flush); err != nil && first == nil {
				first = err
			}
		}
	}
	ids := slices.Collect(maps.Keys(f.active))
	// Drain oldest first, at most one bounded read per path with a backlog.
	slices.SortFunc(ids, func(a, b string) int {
		x, y := f.active[a].missingSince, f.active[b].missingSince
		if x.IsZero() != y.IsZero() {
			if x.IsZero() {
				return 1
			}
			return -1
		}
		if x.IsZero() {
			return 0
		}
		if order := cmp.Compare(f.state[a].Order, f.state[b].Order); order != 0 {
			return order
		}
		if age := x.Compare(y); age != 0 {
			return age
		}
		return strings.Compare(a, b)
	})
	more := false
	blocked := map[string]bool{}
	for _, id := range ids {
		if ctx.Err() != nil {
			first = ctx.Err()
			break
		}
		path := f.state[id].Path
		if blocked[path] {
			continue
		}
		sf := f.active[id]
		backlog, err := f.read(ctx, id, sf, now, flush)
		// The immediate retry hint misses pending multiline groups and
		// partial tails. Only the accepted offset establishes a drain.
		if !sf.missingSince.IsZero() && f.active[id] != nil && (err != nil || f.state[id].Offset < sf.size) {
			blocked[path] = true
		}
		if err != nil {
			if first == nil {
				first = err
			}
			if errors.Is(err, ErrFull) {
				break
			}
		}
		more = more || backlog
	}
	f.stats.Open.Store(uint64(len(f.active)))
	if err := f.save(); err != nil {
		return false, err
	}
	if f.badRoot && first == nil {
		first = errGlobRoot
	}
	if f.limited && first == nil {
		first = errFileLimit
	}
	return more, first
}

// Poll is one immediate discovery and collection pass.
func (f *Files) Poll(ctx context.Context) error {
	_, err := f.scan(ctx, true, false)
	return err
}

// Run retries transient I/O and forwarding failures. A failed sink write
// resumes at the last successful flush, including automatic flushes.
func (f *Files) Run(ctx context.Context) {
	var next, retryWatch time.Time
	var watch *podWatch
	defer func() { watch.stop() }()
	for ctx.Err() == nil {
		if watch != nil {
			select {
			case <-watch.done:
				if watch.err != nil {
					// Recheck authorization with a fresh list. Avoid a tight
					// reconnect loop if only the watch permission is missing.
					f.stats.WatchFailures.Add(1)
					retryWatch = time.Now().Add(max(time.Second, f.cfg.RefreshInterval))
				} else {
					f.stats.WatchRestarts.Add(1)
				}
				// Bursts of edits must not trigger an unbounded number of lists.
				if !sleepFor(ctx, time.Until(watch.started.Add(250*time.Millisecond))) {
					return
				}
				next = time.Time{}
			default:
			}
		}
		discover := !time.Now().Before(next)
		if discover {
			watch.stop()
			watch = nil
			next = time.Now().Add(f.cfg.RefreshInterval)
		}
		more, err := f.scan(ctx, discover, false)
		if ctx.Err() != nil || errors.Is(err, ErrClosed) {
			return
		}
		f.reportStatus(err)
		if discover && err == nil && f.catalog != nil && f.catalog.cfg.Watch && !time.Now().Before(retryWatch) {
			f.mu.Lock()
			if !f.closed {
				watch = f.catalog.startWatch(ctx, f.catalog.version)
			}
			f.mu.Unlock()
		}
		if err == nil && more {
			continue
		}
		if !watch.wait(ctx, min(f.cfg.PollInterval, time.Until(next))) {
			return
		}
	}
}

// Shutdown flushes completed multiline groups and closes all handles. A
// physical line without a newline remains available after a process restart.
func (f *Files) Shutdown(ctx context.Context) error {
	_, err := f.scan(ctx, false, true)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil
	}
	f.closed = true
	for id := range f.active {
		f.detach(id)
	}
	f.stats.Open.Store(0)
	if f.catalog != nil && f.catalog.client != nil {
		f.catalog.client.CloseIdleConnections()
	}
	return errors.Join(err, f.save(), f.lock.Close())
}
