package collector

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

func validateDockerRoot(root string) error {
	if root == "" {
		return nil
	}
	if !filepath.IsAbs(root) || root == "/" || filepath.Clean(root) != root || strings.ContainsAny(root, "\x00\\*?[]{}") {
		return errors.New("Docker log root must be a clean absolute literal directory path")
	}
	dir, err := openLogDir(root)
	if err != nil {
		return errors.New("cannot open Docker log root without following symlinks")
	}
	return dir.Close()
}

const logDirFlags = unix.O_RDONLY | unix.O_CLOEXEC | unix.O_DIRECTORY | unix.O_NOFOLLOW

// Walk from / one component at a time. O_NOFOLLOW only protects the last
// component of each open, including when a directory is being replaced.
func openLogDir(path string) (*os.File, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("invalid log directory")
	}
	// macOS uses system aliases for temporary directories. Use their
	// physical paths directly, without following any user-selected link.
	if runtime.GOOS == "darwin" && (strings.HasPrefix(path, "/var/") || strings.HasPrefix(path, "/tmp/")) {
		path = "/private" + path
	}
	fd, err := unix.Open("/", logDirFlags, 0)
	if err != nil {
		return nil, err
	}
	for part := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		if part == "" {
			continue
		}
		next, err := unix.Openat(fd, part, logDirFlags, 0)
		unix.Close(fd)
		if err != nil {
			return nil, err
		}
		fd = next
	}
	return os.NewFile(uintptr(fd), path), nil
}

// Treat the link text as an assertion about a Docker ID, never as a path
// to open or clean. Even a traversal that would normalize away is invalid.
func dockerContainerID(root, target string) string {
	rel, ok := strings.CutPrefix(target, root+"/")
	id, name, slash := strings.Cut(rel, "/")
	if !ok || !slash || len(id) != 64 || name != id+"-json.log" {
		return ""
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return ""
		}
	}
	return id
}

// Missing, replaced or prohibited links are skipped. Permission and I/O
// errors must instead pause discovery, including reads on existing handles.
func linkError(err error) error {
	switch err {
	case unix.ENOENT, unix.ENOTDIR, unix.ELOOP:
		return nil
	}
	return err
}

func (f *Files) openDockerLog(root *os.File, path string, meta map[string]string) (*os.File, os.FileInfo, error) {
	// fields has already checked the pod path, current pod identity,
	// restart number and exclusions. Reject malformed names offline too.
	for _, key := range []string{"pod_namespace", "pod_name", "pod_uid", "container_name"} {
		name := meta["kubernetes."+key]
		if !validResourceName(name) || strings.ToLower(name) != name || key != "pod_name" && strings.Contains(name, ".") {
			return nil, nil, nil
		}
	}
	if restart := meta["kubernetes.container_restart_count"]; len(restart) > 1 && restart[0] == '0' {
		return nil, nil, nil
	}
	parent, err := openLogDir(filepath.Dir(path))
	if err != nil {
		return nil, nil, linkError(err)
	}
	var buf [4096]byte
	n, err := unix.Readlinkat(int(parent.Fd()), filepath.Base(path), buf[:])
	parent.Close()
	if err == unix.EINVAL { // replaced by a regular file
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, linkError(err)
	}
	if n == len(buf) {
		return nil, nil, nil
	}
	target := string(buf[:n])
	id := dockerContainerID(f.catalog.cfg.DockerRoot, target)
	if id == "" || f.catalog.client != nil && meta["kubernetes.container_id"] != id ||
		target == f.cfg.CheckpointsPath || target == f.cfg.CheckpointsPath+".lock" || matches(f.rules[0].exclude, target) {
		return nil, nil, nil
	}
	dir, err := unix.Openat(int(root.Fd()), id, logDirFlags, 0)
	if err != nil {
		return nil, nil, linkError(err)
	}
	defer unix.Close(dir)
	name := id + "-json.log"
	var st unix.Stat_t
	if err := unix.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, nil, linkError(err)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
		return nil, nil, nil
	}
	fd, err := unix.Openat(dir, name, logFileFlags, 0)
	if err != nil {
		return nil, nil, linkError(err)
	}
	file := os.NewFile(uintptr(fd), path)
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		file.Close()
		return nil, nil, err
	}
	actual := info.Sys().(*syscall.Stat_t)
	if actual.Nlink != 1 || actual.Ino != st.Ino || actual.Dev != st.Dev {
		file.Close()
		return nil, nil, nil
	}
	meta["kubernetes.container_id"] = id
	return file, info, nil
}
