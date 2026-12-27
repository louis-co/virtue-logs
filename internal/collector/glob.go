package collector

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

type glob struct {
	root    string
	parts   []string
	literal bool
}

func alternatives(pattern string) ([]string, error) {
	queue := []string{pattern}
	var expanded []string
	for len(queue) > 0 {
		s := queue[0]
		queue = queue[1:]
		left, right := -1, -1
		for i := 0; i < len(s); i++ {
			if s[i] == '\\' {
				i++
				continue
			}
			if s[i] == '{' {
				left = i
			}
			if s[i] == '}' && left >= 0 {
				right = i
				break
			}
		}
		if left < 0 {
			expanded = append(expanded, s)
			continue
		}
		if right < 0 {
			return nil, errors.New("unterminated glob alternatives")
		}
		for alt := range strings.SplitSeq(s[left+1:right], ",") {
			if len(queue)+len(expanded) >= 64 {
				return nil, errors.New("too many glob alternatives")
			}
			queue = append(queue, s[:left]+alt+s[right+1:])
		}
	}
	return expanded, nil
}

func compileGlob(pattern string) ([]glob, error) {
	if pattern == "" || len(pattern) > 4096 || strings.HasSuffix(pattern, "/") {
		return nil, errors.New("glob must identify files")
	}
	expanded, err := alternatives(pattern)
	if err != nil {
		return nil, err
	}
	var out []glob
	for _, s := range expanded {
		abs, err := filepath.Abs(s)
		if err != nil {
			return nil, err
		}
		parts := strings.Split(strings.TrimPrefix(abs, "/"), "/")
		if len(parts) > 128 {
			return nil, errors.New("too many glob path segments")
		}
		root := "/"
		n := 0
		for i, part := range parts {
			if n == i && !strings.ContainsAny(part, "*?[\\") {
				root = filepath.Join(root, part)
				n++
			}
			parts[i] = strings.ReplaceAll(part, "[!", "[^")
			if _, err := filepath.Match(parts[i], ""); err != nil {
				return nil, err
			}
		}
		if info, err := os.Stat(root); err == nil && n == len(parts) && info.IsDir() {
			return nil, fmt.Errorf("glob points to directory %q", root)
		}
		out = append(out, glob{root: root, parts: parts[n:], literal: n == len(parts)})
	}
	return out, nil
}

// match returns both an exact match and whether descending further can
// produce matches. ** stays active across arbitrary non-hidden directories.
func (g glob) match(path string) (bool, bool) {
	if g.literal {
		return g.root == path, false
	}
	rel, err := filepath.Rel(g.root, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, "../") {
		return false, false
	}
	if rel == "." {
		return false, true
	}
	active := make([]bool, len(g.parts)+1)
	next := make([]bool, len(active))
	active[0] = true
	for name := range strings.SplitSeq(rel, "/") {
		clear(next)
		for i, part := range g.parts {
			if !active[i] {
				continue
			}
			if part == "**" {
				active[i+1] = true
				if !strings.HasPrefix(name, ".") {
					next[i] = true
				}
				continue
			}
			if strings.HasPrefix(name, ".") && !strings.HasPrefix(part, ".") {
				continue
			}
			if ok, _ := filepath.Match(part, name); ok {
				next[i+1] = true
			}
		}
		active, next = next, active
	}
	deeper := false
	for i, part := range g.parts {
		if active[i] {
			deeper = true
			if part == "**" {
				active[i+1] = true
			}
		}
	}
	return active[len(g.parts)], deeper
}

func matches(patterns []glob, path string) bool {
	for _, g := range patterns {
		if ok, _ := g.match(path); ok {
			return true
		}
	}
	return false
}

func compressed(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".gz", ".bz2", ".xz", ".zip", ".zst", ".zstd", ".lz4", ".br":
		return true
	}
	return false
}

func (f *Files) walk(ctx context.Context, g glob, podLinks bool, visit func(string) error) error {
	root := g.root
	// WalkDir does not descend through links. Use the physical directory
	// only for Darwin's system aliases, keeping logical labels and rules.
	if runtime.GOOS == "darwin" && !g.literal && (root == "/tmp" || root == "/var") {
		if target, err := os.Readlink(root); err == nil && (target == "private"+root || target == "/private"+root) {
			root = "/private" + root
		}
	}
	return filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsNotExist(err) && (!f.initial || g.literal) {
				return nil
			}
			return err
		}
		// A broad glob or an explicit path must never feed the private
		// quarantine back into an input, even across collector types.
		if d.IsDir() && d.Name() == quarantineName {
			return fs.SkipDir
		}
		if path == root && (strings.Contains(path, "/"+quarantineName+"/") || f.quarantineRoot(path, d.IsDir())) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if path == root && !g.literal && !d.IsDir() {
			return errGlobRoot
		}
		if root != g.root {
			path = g.root + path[len(root):]
		}
		link := d.Type()&os.ModeSymlink != 0
		if link && !podLinks {
			return nil
		}
		if !g.literal && strings.Count(path[len(g.root):], "/") > 128 {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		matched, deeper := g.match(path)
		if d.IsDir() {
			if !deeper {
				return fs.SkipDir
			}
			return nil
		}
		// WalkDir never descends into a link. The pod collector validates
		// matching leaves separately, without following the link itself.
		if matched && (d.Type().IsRegular() || link) && !compressed(path) {
			return visit(path)
		}
		return nil
	})
}
