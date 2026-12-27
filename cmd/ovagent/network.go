package main

import (
	"context"
	"errors"
	"flag"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
	proxyproto "github.com/pires/go-proxyproto"
)

const defaultHTTPAddress = "127.0.0.1:9429"

type boolList []bool

func (p *boolList) IsBoolFlag() bool { return true }
func (p *boolList) String() string {
	if p == nil {
		return ""
	}
	var fields []string
	for _, v := range *p {
		fields = append(fields, strconv.FormatBool(v))
	}
	return strings.Join(fields, ",")
}
func (p *boolList) Set(s string) error {
	for value := range strings.SplitSeq(s, ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			value = "false"
		}
		v, err := strconv.ParseBool(value)
		if err != nil {
			return errors.New("invalid boolean")
		}
		*p = append(*p, v)
	}
	return nil
}

func (h *listenerOptions) networkFlags(fs *flag.FlagSet) {
	fs.Func("httpListenAddr", "HTTP listeners, default "+defaultHTTPAddress+", repeat or use comma lists, empty disables HTTP", func(raw string) error {
		if raw == "" {
			h.addresses = append(h.addresses, "")
			return nil
		}
		items, err := ql.Split(raw, ',')
		if err != nil {
			return errors.New("invalid listener list")
		}
		for _, v := range items {
			address, err := ql.Unquote(strings.TrimSpace(v))
			if err != nil || address == "" {
				return errors.New("empty listener")
			}
			h.addresses = append(h.addresses, address)
		}
		return nil
	})
	fs.Var(&h.proxy, "httpListenAddr.useProxyProtocol", "require a PROXY v1/v2 header at the corresponding TCP listener")
	fs.BoolVar(&h.tcp6, "enableTCP6", false, "also accept IPv6 on wildcard TCP listeners")
	fs.DurationVar(&h.connTimeout, "http.connTimeout", 2*time.Minute, "retire old HTTP connections after the next response, zero disables")
	fs.BoolVar(&h.omitHostname, "http.header.disableServerHostname", true, "omit the X-Server-Hostname response header")
	fs.BoolVar(&h.disableCORS, "http.disableCORS", false, "disable any configured browser origin")
	fs.StringVar(&h.corsOrigin, "http.corsOrigin", "", "one trusted browser origin for ingestion and metrics, disabled by default")
}

func (h *listenerOptions) listeners() []string {
	if h.addresses == nil {
		return []string{defaultHTTPAddress}
	}
	if len(h.addresses) == 1 && h.addresses[0] == "" {
		return nil
	}
	return h.addresses
}
func (h *listenerOptions) requireProxy(i int) bool {
	return i < len(h.proxy) && h.proxy[i]
}

func (h *listenerOptions) encrypted(i int) bool {
	return h.tls.enabled(i)
}

func (b boolList) enabled(i int) bool {
	return len(b) == 1 && b[0] || i < len(b) && b[i]
}

func (h *listenerOptions) identity(name string, i int) string {
	if len(h.identities[name]) == 1 {
		return h.identities[name][0]
	}
	return h.identities.get(name, i)
}

func (h *listenerOptions) validateAddresses(probe bool) error {
	addresses := h.listeners()
	if len(h.proxy) > len(addresses) {
		return errors.New("more PROXY options than HTTP listeners")
	}
	if err := h.validateTLS(probe); err != nil {
		return err
	}
	for i, address := range addresses {
		if socket, ok := strings.CutPrefix(address, "unix:"); ok {
			if h.encrypted(i) || h.requireProxy(i) || !filepath.IsAbs(socket) {
				return errors.New("Unix listeners need an absolute path without TLS or PROXY protocol")
			}
			continue
		}
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return errors.New("invalid HTTP listener address")
		}
		if !probe && !h.encrypted(i) && slices.Contains(h.tls, true) && host != "localhost" && !net.ParseIP(host).IsLoopback() {
			return errors.New("cleartext alongside TLS requires a loopback address or a private Unix socket")
		}
	}
	return nil
}

func (h *listenerOptions) listenTCP(addr string, protect bool) (net.Listener, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, errors.New("invalid TCP listener address")
	}
	network := "tcp4"
	if h.tcp6 || strings.Contains(host, ":") {
		network = "tcp"
	}
	// Resolve once and check the actual target before opening a socket.
	if protect {
		target, err := net.ResolveTCPAddr(network, addr)
		if err != nil || !target.IP.IsLoopback() {
			return nil, errors.New("this listener requires TLS outside loopback")
		}
		addr = target.String()
	}
	l, err := net.Listen(network, addr)
	if err != nil {
		return nil, errors.New("cannot bind TCP listener")
	}
	return l, nil
}

func (h *listenerOptions) listenHTTP(addr string, index int, protect bool) (net.Listener, error) {
	if file, ok := strings.CutPrefix(addr, "unix:"); ok {
		l, err := net.Listen("unix", file)
		if err != nil {
			return nil, errors.New("cannot bind Unix listener")
		}
		if err := os.Chmod(file, 0600); err != nil {
			l.Close()
			return nil, errors.New("cannot restrict Unix socket permissions")
		}
		return l, nil
	}
	l, err := h.listenTCP(addr, protect)
	if err != nil || !h.requireProxy(index) {
		return l, err
	}
	return &proxyproto.Listener{Listener: l, ReadHeaderTimeout: 5 * time.Second,
		ConnPolicy: func(proxyproto.ConnPolicyOptions) (proxyproto.Policy, error) { return proxyproto.REQUIRE, nil },
	}, nil
}

type openedAt struct{}

func connectionTime(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, openedAt{}, time.Now())
}
