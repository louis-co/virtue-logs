package backup

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/store"
)

// Source creates a consistent set of hard-linked snapshots through a local
// storage server. A separately supplied path pins all filesystem reads.
type Source struct {
	URL, StorageDataPath                             string
	BearerTokenEnv, UsernameEnv, PasswordEnv, CAFile string
	ClientCertEnv, ClientKeyEnv                      string
	Timeout                                          time.Duration
}

func (s Source) request(ctx context.Context, prefix string, dry bool) ([]string, error) {
	base, err := url.Parse(s.URL)
	if err != nil || base.Scheme != "http" && base.Scheme != "https" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Hostname() != "localhost" && !net.ParseIP(base.Hostname()).IsLoopback() {
		return nil, errors.New("snapshot server must be a loopback HTTP(S) origin with an optional path prefix and no credentials or query")
	}
	if s.Timeout == 0 {
		s.Timeout = 2 * time.Minute
	}
	if s.Timeout < 0 {
		return nil, errors.New("invalid local server timeout")
	}
	root, err := localPath(s.StorageDataPath)
	if err != nil {
		return nil, err
	}
	dir, err := openDir(root)
	if err != nil {
		return nil, err
	}
	dir.Close()
	if s.UsernameEnv != "" && s.BearerTokenEnv != "" || (s.UsernameEnv == "") != (s.PasswordEnv == "") {
		return nil, errors.New("configure one bearer token or a paired Basic username and password")
	}
	action := "snapshot/create"
	if dry {
		action = "list"
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/internal/partition/" + action
	base.RawPath = ""
	body := url.Values{"partition_prefix": {prefix}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), strings.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid local snapshot request")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for _, key := range []string{s.BearerTokenEnv, s.UsernameEnv, s.PasswordEnv} {
		if key != "" && (os.Getenv(key) == "" || strings.ContainsAny(os.Getenv(key), "\r\n")) {
			return nil, errors.New("missing or invalid snapshot credential environment variable")
		}
	}
	if s.BearerTokenEnv != "" {
		req.Header.Set("Authorization", "Bearer "+os.Getenv(s.BearerTokenEnv))
	}
	if s.UsernameEnv != "" {
		req.SetBasicAuth(os.Getenv(s.UsernameEnv), os.Getenv(s.PasswordEnv))
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if (s.CAFile != "" || s.ClientCertEnv != "" || s.ClientKeyEnv != "") && base.Scheme != "https" {
		return nil, errors.New("TLS options require an HTTPS snapshot server")
	}
	if s.ClientCertEnv != "" || s.ClientKeyEnv != "" {
		if s.ClientCertEnv == "" || s.ClientKeyEnv == "" {
			return nil, errors.New("set both client certificate and key environment variable names")
		}
		cert, err := tls.X509KeyPair([]byte(os.Getenv(s.ClientCertEnv)), []byte(os.Getenv(s.ClientKeyEnv)))
		if err != nil {
			return nil, errors.New("invalid or missing client certificate and key")
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}
	if s.CAFile != "" {
		pem, err := os.ReadFile(s.CAFile)
		tlsConfig.RootCAs = x509.NewCertPool()
		if err != nil || !tlsConfig.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("invalid local CA bundle")
		}
	}
	tr := &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}
	tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		if host == "localhost" {
			host = "127.0.0.1"
		}
		if !net.ParseIP(host).IsLoopback() {
			return nil, errors.New("refusing non-local address")
		}
		return (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(host, port))
	}
	client := http.Client{Timeout: s.Timeout, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return nil, errors.New("local snapshot request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("snapshot server returned HTTP %d", res.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, maxMetadata+1))
	var paths []string
	if err != nil || len(b) > maxMetadata || json.Unmarshal(b, &paths) != nil || len(paths) > maxDays {
		return nil, errors.New("invalid snapshot server response")
	}
	if dry {
		days := paths[:0]
		for _, day := range paths {
			if !validDay(day) {
				return nil, errors.New("invalid partition from server")
			}
			if strings.HasPrefix(day, prefix) {
				days = append(days, day)
			}
		}
		slices.Sort(days)
		if len(slices.Compact(days)) != len(days) {
			return nil, errors.New("duplicate partition from server")
		}
		return days, nil
	}
	for i, p := range paths {
		abs, err := localPath(p)
		if err != nil || !filepath.IsAbs(p) || !validSnapshot(filepath.Base(abs)) {
			return nil, errors.New("invalid snapshot path from server")
		}
		dayDir := filepath.Dir(abs)
		if !validDay(filepath.Base(dayDir)) || !strings.HasPrefix(filepath.Base(dayDir), prefix) || filepath.Dir(dayDir) != filepath.Join(root, "snapshots") {
			return nil, errors.New("snapshot response outside requested storage root or date range")
		}
		paths[i] = abs
	}
	return paths, nil
}

func sources(paths []string, prefix string) (map[string]string, error) {
	days := make(map[string]string)
	if len(paths) > maxDays {
		return nil, errors.New("too many snapshots")
	}
	for _, path := range paths {
		abs, err := localPath(path)
		if err != nil {
			return nil, err
		}
		day := filepath.Base(filepath.Dir(abs))
		if !validDay(day) || !validSnapshot(filepath.Base(abs)) {
			return nil, errors.New("expected a snapshot directory ending with YYYYMMDD/YYYYMMDDhhmmss-ID")
		}
		if !strings.HasPrefix(day, prefix) {
			continue
		}
		if days[day] != "" {
			return nil, fmt.Errorf("more than one snapshot selected for %s", day)
		}
		days[day] = abs
	}
	if len(days) == 0 {
		return nil, errors.New("no matching snapshots")
	}
	return days, nil
}

func inspect(ctx context.Context, day, path string, buf []byte) (partition, error) {
	p := partition{Day: day, Snapshot: filepath.Base(path)}
	dir, err := openDir(path)
	if err != nil {
		return p, err
	}
	defer dir.Close()
	file, size, err := openRegular(dir, "manifest.json")
	if err != nil {
		return p, err
	}
	if size <= 0 || size > maxDayManifest {
		file.Close()
		return p, errors.New("invalid partition manifest size")
	}
	raw, err := io.ReadAll(io.LimitReader(file, size+1))
	file.Close()
	if err != nil || int64(len(raw)) != size {
		return p, errors.New("cannot read partition manifest")
	}
	m, err := parseDay(raw)
	if err != nil {
		return p, err
	}
	files, err := dir.ReadDir(len(m.Parts) + 2)
	if err != nil || len(files) != len(m.Parts)+1 {
		return p, errors.New("snapshot has missing or unlisted files")
	}
	p.Files = append(p.Files, entry{Name: "manifest.json", Size: size, Sum: sumBytes(raw)})
	for _, name := range m.Parts {
		if err := ctx.Err(); err != nil {
			return p, err
		}
		f, n, err := openRegular(dir, name)
		if err != nil {
			return p, err
		}
		rows, err := store.VerifyPart(ctx, f, n, day)
		if err != nil {
			f.Close()
			return p, fmt.Errorf("verify %s: %w", name, err)
		}
		sum, err := copyChecked(ctx, nil, io.NewSectionReader(f, 0, n), n, "", buf)
		f.Close()
		if err != nil {
			return p, err
		}
		p.Files = append(p.Files, entry{Name: name, Size: n, Sum: sum})
		p.Rows += rows
	}
	return p, nil
}
