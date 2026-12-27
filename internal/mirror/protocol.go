// Package mirror defines the short-lived ovagent delivery barrier used by
// ovmigrate. It controls delivery only. The relay continues to sync new rows.
package mirror

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"golang.org/x/net/idna"
	"net"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"
)

const (
	Path    = "/internal/mirror"
	Version = "ovmirror/v1"
	MaxHold = 5 * time.Minute
)

type Request struct {
	Version    string    `json:"version"`
	Action     string    `json:"action"`
	ID         string    `json:"id,omitempty"`
	Targets    [2]string `json:"targets,omitempty"`
	HoldMillis int64     `json:"hold_ms,omitempty"`
}

type State struct {
	Version  string    `json:"version"`
	ID       string    `json:"id"`
	Targets  [2]string `json:"targets"`
	Pending  int       `json:"pending_packets"`
	Buffered uint64    `json:"buffered_rows"`
	Healthy  bool      `json:"healthy"`
	Released bool      `json:"released"`
}

// Bind a check to the two specific receiver roots without disclosing the
// remote URLs or using either server's credentials on the relay.
func Targets(a, b string) ([2]string, error) {
	var result [2]string
	for i, raw := range []string{a, b} {
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" || u.RawPath != "" || (u.Scheme != "http" && u.Scheme != "https") {
			return result, errors.New("mirror requires two HTTP(S) server roots")
		}
		u.Path = strings.TrimRight(u.Path, "/")
		if u.Path != "" && path.Clean(u.Path) != u.Path {
			return result, errors.New("invalid mirror server prefix")
		}
		// Use a canonical authority so an explicit default port or an
		// alternate spelling of an IPv6 address cannot create a replica.
		host := strings.TrimSuffix(u.Hostname(), ".")
		if ip, err := netip.ParseAddr(host); err == nil {
			if ip.Zone() != "" {
				return result, errors.New("mirror does not accept scoped addresses")
			}
			host = ip.Unmap().String()
		} else {
			host, err = idna.Lookup.ToASCII(host)
			if err != nil || host == "" || strings.Contains(host, ":") {
				return result, errors.New("invalid mirror hostname")
			}
			host = strings.ToLower(host)
		}
		port := 80
		if u.Scheme == "https" {
			port = 443
		}
		if p := u.Port(); p != "" {
			n, err := strconv.ParseUint(p, 10, 16)
			if err != nil || n == 0 {
				return result, errors.New("invalid mirror port")
			}
			port = int(n)
		} else if strings.HasSuffix(u.Host, ":") {
			return result, errors.New("empty mirror port")
		}
		u.Host = net.JoinHostPort(host, strconv.Itoa(port))
		digest := sha256.Sum256([]byte(u.String()))
		result[i] = hex.EncodeToString(digest[:])
	}
	if result[0] == result[1] {
		return result, errors.New("mirror requires distinct receivers")
	}
	if result[0] > result[1] {
		result[0], result[1] = result[1], result[0]
	}
	return result, nil
}
