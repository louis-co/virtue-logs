package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

var (
	errHistoryPath    = errors.New("use a local history path in a trusted directory without symlinks or parent traversal")
	errHistoryMode    = errors.New("use a private, owned regular history file with mode 0600")
	errHistoryChanged = errors.New("history changed in another session")
	errHistoryWrite   = errors.New("cannot save private history")
)

// Pin the parent for all operations, including staging and publication.
// Never include filenames, OS errors or record contents in diagnostics.
func historyDir(path string) (*os.File, string, error) {
	if strings.TrimSpace(path) == "" || !safeHistoryText(path) || strings.ContainsAny(path, "\t\n") ||
		strings.HasSuffix(path, "/") || filepath.Base(path) == "." || strings.Contains("/"+path+"/", "/../") {
		return nil, "", errHistoryPath
	}
	parent, err := filepath.Abs(filepath.Dir(path))
	if err != nil {
		return nil, "", errHistoryPath
	}
	// System aliases on macOS, including the temporary directory root.
	if runtime.GOOS == "darwin" {
		for _, alias := range []string{"/tmp", "/var"} {
			if parent == alias || strings.HasPrefix(parent, alias+"/") {
				if link, _ := os.Readlink(alias); link == "private"+alias || link == "/private"+alias {
					parent = "/private" + parent
				}
			}
		}
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	fd, err := unix.Open("/", flags, 0)
	if err != nil {
		return nil, "", errHistoryPath
	}
	for part := range strings.SplitSeq(parent, "/") {
		if part == "" {
			continue
		}
		next, err := unix.Openat(fd, part, flags, 0)
		unix.Close(fd)
		if err != nil {
			return nil, "", errHistoryPath
		}
		fd = next
	}
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || st.Mode&0022 != 0 || int(st.Uid) != os.Geteuid() {
		unix.Close(fd)
		return nil, "", errHistoryPath
	}
	return os.NewFile(uintptr(fd), parent), filepath.Base(path), nil
}

func sameHistory(a, b *unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Size == b.Size && a.Mtim == b.Mtim && a.Ctim == b.Ctim
}

func (h *history) read(ctx context.Context, path string, importing bool, record func(string) error) error {
	dir, name, err := historyDir(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	fd := int(dir.Fd())
	var initial, current unix.Stat_t
	err = unix.Fstatat(fd, name, &initial, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) && !importing {
		return nil
	}
	if err != nil {
		return errors.New("cannot locate history file")
	}
	mode := initial.Mode & 07777
	if initial.Mode&unix.S_IFMT != unix.S_IFREG || initial.Nlink != 1 || int(initial.Uid) != os.Geteuid() ||
		mode != 0600 && !(importing && mode == 0400) {
		return errHistoryMode
	}
	if initial.Size <= 0 || initial.Size > 8*maxHistoryBytes {
		return errors.New("history file empty or larger than 16 MiB")
	}
	fileFD, err := unix.Openat(fd, name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return errors.New("cannot open history file")
	}
	f := os.NewFile(uintptr(fileFD), name)
	defer f.Close()
	if unix.Fstat(fileFD, &current) != nil || !sameHistory(&initial, &current) {
		return errHistoryChanged
	}
	r := &io.LimitedReader{R: f, N: initial.Size + 1}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 4096), 8*maxHistoryLine)
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := record(sc.Text()); err != nil {
			return err
		}
	}
	if sc.Err() != nil {
		return errors.New("cannot read history or record too large")
	}
	if r.N != 1 || unix.Fstatat(fd, name, &current, unix.AT_SYMLINK_NOFOLLOW) != nil || !sameHistory(&initial, &current) {
		return errHistoryChanged
	}
	if !importing {
		h.last = &initial
	}
	return nil
}

func (h *history) save() error {
	return h.write(context.Background())
}

func (h *history) write(ctx context.Context) error {
	if h.path == "" {
		return nil
	}
	dir, name, err := historyDir(h.path)
	if err != nil {
		return err
	}
	defer dir.Close()
	fd := int(dir.Fd())
	tmp := ".open-vlogscli-history-" + rand.Text()
	fileFD, err := unix.Openat(fd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
	if err != nil {
		return errHistoryWrite
	}
	defer func() {
		if tmp != "" {
			_ = unix.Unlinkat(fd, tmp, 0)
		}
	}()
	f := os.NewFile(uintptr(fileFD), tmp)
	defer f.Close()
	w := bufio.NewWriter(f)
	if _, err := fmt.Fprintln(w, historyMarker); err != nil {
		return errHistoryWrite
	}
	enc := json.NewEncoder(w)
	for _, q := range h.queries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if enc.Encode(q) != nil {
			return errHistoryWrite
		}
	}
	var staged, current unix.Stat_t
	if w.Flush() != nil || f.Sync() != nil || unix.Fstat(fileFD, &staged) != nil || staged.Mode&0777 != 0600 || f.Close() != nil {
		return errHistoryWrite
	}
	// Serialize snapshot checks with other Open VLogs shells.
	if unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) != nil ||
		unix.Fstatat(fd, tmp, &current, unix.AT_SYMLINK_NOFOLLOW) != nil || !sameHistory(&staged, &current) {
		return errHistoryChanged
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if h.last == nil {
		// An import always takes this branch. Linkat cannot overwrite even
		// a dangling symlink or a destination created during the import.
		if err := unix.Linkat(fd, tmp, fd, name, 0); err != nil {
			if errors.Is(err, unix.EEXIST) {
				return errors.New("history destination exists, choose a new -historyFile")
			}
			return errHistoryWrite
		}
		if unix.Unlinkat(fd, tmp, 0) != nil {
			return errHistoryWrite
		}
	} else {
		if unix.Fstatat(fd, name, &current, unix.AT_SYMLINK_NOFOLLOW) != nil || !sameHistory(h.last, &current) {
			return errHistoryChanged
		}
		if unix.Renameat(fd, tmp, fd, name) != nil {
			return errHistoryWrite
		}
	}
	tmp = ""
	if unix.Fstatat(fd, name, &current, unix.AT_SYMLINK_NOFOLLOW) != nil || current.Dev != staged.Dev || current.Ino != staged.Ino {
		return errHistoryChanged
	}
	h.last = &current
	return nil
}
