// Package credential resolves credentials without including secrets or their
// locations in diagnostics. Reopening the file supports atomic rotation.
package credential

import (
	"errors"
	"io"
	"os"
	"strings"
	"syscall"
)

type Source struct {
	Env, File string
	literal   string
}

// Value recognizes local environment and file references. A literal is supported
// for compatibility with programs that supply configuration through envflag.
// Keep credentials out of argv, including flags populated via shell expansion.
func Value(v string) (Source, error) {
	if name, ok := strings.CutPrefix(v, "env:"); ok {
		if name == "" || strings.ContainsAny(name, "=\x00\r\n") {
			return Source{}, errors.New("invalid credential environment reference")
		}
		return Source{Env: name}, nil
	}
	if path, ok := strings.CutPrefix(v, "file://"); ok {
		// VictoriaLogs uses raw absolute paths or explicit relative paths.
		// Do not reinterpret a host name, URL escapes, or fragments.
		if !(strings.HasPrefix(path, "/") || strings.HasPrefix(path, "./") || strings.HasPrefix(path, "../")) ||
			strings.ContainsAny(path, "\\?#\x00\r\n") {
			return Source{}, errors.New("invalid local credential file reference")
		}
		return Source{File: path}, nil
	}
	if name, ok := strings.CutPrefix(v, "%{"); ok && strings.HasSuffix(name, "}") {
		name = strings.TrimSuffix(name, "}")
		if name == "" || strings.ContainsAny(name, "{}=\x00\r\n") {
			return Source{}, errors.New("invalid credential environment reference")
		}
		return Source{Env: name}, nil
	}
	// Never fall back to using a reference itself as a password or token.
	// Network retrieval is deliberately limited to startup flags.
	lower := strings.ToLower(strings.TrimSpace(v))
	if strings.Contains(v, "://") || strings.Contains(v, "%{") || strings.HasPrefix(lower, "file:") ||
		strings.HasPrefix(lower, "env:") || strings.HasPrefix(lower, "https:") || strings.HasPrefix(lower, "http:") {
		return Source{}, errors.New("invalid or unsupported credential reference")
	}
	return Source{literal: v}, nil
}

func (s Source) Configured() bool { return s.Env != "" || s.File != "" || s.literal != "" }

func (s Source) Read() (string, error) {
	var value string
	switch {
	case s.Env != "" && s.File != "" || s.literal != "" && (s.Env != "" || s.File != ""):
		return "", errors.New("choose one credential source")
	case s.Env != "":
		value = os.Getenv(s.Env)
	case s.File != "":
		f, err := os.OpenFile(s.File, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOCTTY, 0)
		if err != nil {
			return "", errors.New("cannot open credential file")
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil || !info.Mode().IsRegular() {
			return "", errors.New("credential file must be a regular file")
		}
		secret, err := readLine(f)
		if err == nil && secret == "file://"+s.File {
			return "", errors.New("credential file contains its own reference")
		}
		return secret, err
	case s.literal != "":
		value = s.literal
	default:
		return "", nil
	}
	return validate(value)
}

func readLine(r io.Reader) (string, error) {
	b, err := io.ReadAll(io.LimitReader(r, (64<<10)+1))
	if err != nil || len(b) > 64<<10 {
		return "", errors.New("cannot read credential")
	}
	value := string(b)
	if line, ok := strings.CutSuffix(value, "\n"); ok {
		value = strings.TrimSuffix(line, "\r")
	}
	return validate(value)
}

func validate(value string) (string, error) {
	if strings.TrimSpace(value) == "" || len(value) > 64<<10 || strings.ContainsAny(value, "\r\n\x00") {
		return "", errors.New("credential is empty or invalid")
	}
	return value, nil
}
