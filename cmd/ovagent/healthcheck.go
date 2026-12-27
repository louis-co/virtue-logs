package main

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// Probe a running listener without opening the queue or requiring write
// credentials. Wildcard bind addresses resolve to the local interface.
func (h *listenerOptions) checkHealth(ctx context.Context, liveness bool) error {
	addresses := h.listeners()
	if len(addresses) == 0 {
		return errors.New("cannot probe a disabled HTTP listener")
	}
	for i, addr := range addresses {
		if err := h.probeOptions(i).probe(ctx, addr, h.encrypted(i), liveness, h.requireProxy(i)); err != nil {
			return err
		}
	}
	return nil
}

func (h *listenerOptions) probe(ctx context.Context, address string, secure, liveness, proxy bool) error {
	network, endpoint, hostport := "tcp", address, address
	if file, ok := strings.CutPrefix(address, "unix:"); ok {
		network, endpoint, hostport = "unix", file, "localhost"
	} else {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return errors.New("invalid HTTP listener address")
		}
		if host == "" || net.ParseIP(host).IsUnspecified() {
			if ip := net.ParseIP(host); ip != nil && ip.To4() == nil {
				host = "::1"
			} else {
				host = "127.0.0.1"
			}
		}
		hostport = net.JoinHostPort(host, port)
		endpoint = hostport
	}
	scheme := "http"
	if secure {
		scheme = "https"
	}
	path := "/ready"
	if liveness {
		path = "/health"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+hostport+h.pathPrefix+path, nil)
	if err != nil {
		return errors.New("invalid health endpoint")
	}
	roots, err := trustBundle(h.probeCA)
	if err != nil {
		return err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: h.probeName}
	if h.probeCert != "" {
		pair, err := tls.LoadX509KeyPair(h.probeCert, h.probeKey)
		if err != nil {
			return errors.New("cannot load probe client certificate and key")
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, endpoint)
		if err != nil {
			return nil, err
		}
		if proxy {
			_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
			if _, err := io.WriteString(conn, "PROXY UNKNOWN\r\n"); err != nil {
				conn.Close()
				return nil, err
			}
			_ = conn.SetWriteDeadline(time.Time{})
		}
		return conn, nil
	}
	client := &http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true, TLSClientConfig: cfg, DialContext: dial},
		Timeout:       3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	res, err := client.Do(req)
	if err != nil {
		return errors.New("agent health request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return errors.New("agent reported unhealthy")
	}
	return nil
}
