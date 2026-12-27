package backup

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/sys/unix"
)

// Resolve system-owned macOS aliases explicitly. Other symlinks, including
// intermediate components of the user-selected path, are never followed.
func localPath(path string) (string, error) {
	if path == "" || strings.IndexByte(path, 0) >= 0 {
		return "", errors.New("missing or invalid local path")
	}
	for p := range strings.SplitSeq(path, "/") {
		if p == ".." {
			return "", errors.New("parent traversal in local path")
		}
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if runtime.GOOS == "darwin" {
		for _, alias := range []string{"/var", "/tmp", "/etc"} {
			if abs == alias || strings.HasPrefix(abs, alias+"/") {
				dest, err := os.Readlink(alias)
				if err == nil && (dest == "private"+alias || dest == "/private"+alias) {
					abs = "/private" + abs
				}
			}
		}
	}
	return abs, nil
}

func openDir(path string) (*os.File, error) {
	abs, err := localPath(path)
	if err != nil {
		return nil, err
	}
	const flags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	fd, err := unix.Open("/", flags, 0)
	if err != nil {
		return nil, err
	}
	for segment := range strings.SplitSeq(strings.TrimPrefix(abs, "/"), "/") {
		if segment == "" {
			continue
		}
		next, err := unix.Openat(fd, segment, flags, 0)
		_ = unix.Close(fd)
		if err != nil {
			return nil, fmt.Errorf("open directory %q without symlinks: %w", abs, err)
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), abs), nil
}

func openRegular(dir *os.File, name string) (*os.File, int64, error) {
	if filepath.Base(name) != name || name == "." || name == ".." || name == "" {
		return nil, 0, errors.New("invalid file name")
	}
	fd, err := unix.Openat(int(dir.Fd()), name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, 0, fmt.Errorf("open %q: %w", name, err)
	}
	f := os.NewFile(uintptr(fd), filepath.Join(dir.Name(), name))
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		f.Close()
		return nil, 0, fmt.Errorf("%q is not a readable regular file", name)
	}
	return f, st.Size(), nil
}

func openArchive(path string) (*os.File, int64, error) {
	abs, err := localPath(path)
	if err != nil {
		return nil, 0, err
	}
	dir, err := openDir(filepath.Dir(abs))
	if err != nil {
		return nil, 0, err
	}
	defer dir.Close()
	return openRegular(dir, filepath.Base(abs))
}

// Publication must never replace a destination created after preflight.
// On BSD we can link a file exclusively, but cannot do this for a tree.
const linkArchives = runtime.GOOS == "freebsd" || runtime.GOOS == "openbsd"

type target struct {
	dir         *os.File
	root        *os.Root
	identity    os.FileInfo
	name, stage string
}

func newTarget(path string) (*target, error) {
	abs, err := localPath(path)
	if err != nil {
		return nil, err
	}
	if abs == "/" {
		return nil, errors.New("invalid target")
	}
	parent := filepath.Dir(abs)
	dir, err := openDir(parent)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		dir.Close()
		return nil, err
	}
	t := &target{dir: dir, root: root, name: filepath.Base(abs)}
	a, aerr := dir.Stat()
	b, berr := root.Stat(".")
	if aerr != nil || berr != nil || !os.SameFile(a, b) {
		t.close()
		return nil, errors.New("target parent changed while opening")
	}
	if _, err := root.Lstat(t.name); !os.IsNotExist(err) {
		t.close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("target %q already exists: %w", abs, os.ErrExist)
	}
	return t, nil
}

func (t *target) createFile() (*os.File, error) {
	stage := ".ovbackup-" + rand.Text()
	f, err := t.root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	t.stage, t.identity = stage, st
	return f, nil
}
func (t *target) createTree() (*os.Root, error) {
	stage := ".ovrestore-" + rand.Text()
	if err := t.root.Mkdir(stage, 0700); err != nil {
		return nil, err
	}
	st, err := t.root.Lstat(stage)
	if err != nil || !st.IsDir() {
		return nil, errors.New("cannot identify restore staging directory")
	}
	t.stage, t.identity = stage, st
	tree, err := t.root.OpenRoot(stage)
	if err != nil {
		return nil, err
	}
	actual, err := tree.Stat(".")
	if err != nil || !os.SameFile(actual, st) {
		tree.Close()
		return nil, errors.New("restore staging directory changed while opening")
	}
	return tree, nil
}

func (t *target) originalStage() bool {
	if t.stage == "" || t.identity == nil {
		return false
	}
	st, err := t.root.Lstat(t.stage)
	return err == nil && os.SameFile(st, t.identity)
}

func (t *target) close() {
	if t.originalStage() {
		_ = t.root.RemoveAll(t.stage)
	}
	_ = t.root.Close()
	_ = t.dir.Close()
}

func (t *target) publish() error {
	if !t.originalStage() {
		return errors.New("staging path changed before publication")
	}
	if linkArchives && t.identity.Mode().IsRegular() {
		if err := t.root.Link(t.stage, t.name); err != nil {
			return fmt.Errorf("cannot link archive without overwriting: %w", err)
		}
		if err := t.root.Remove(t.stage); err != nil {
			return fmt.Errorf("archive published but staging link removal failed: %w", err)
		}
	} else if err := renameExclusive(int(t.dir.Fd()), t.stage, t.name); err != nil {
		return fmt.Errorf("cannot publish without overwriting: %w", err)
	}
	t.stage = ""
	if err := t.dir.Sync(); err != nil {
		return fmt.Errorf("target published but parent directory sync failed: %w", err)
	}
	return nil
}

func syncDirectory(root *os.Root, name string) error {
	dir, err := root.Open(name)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
