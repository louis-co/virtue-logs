package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/certificates"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logging"
	proxyproto "github.com/pires/go-proxyproto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func (o *networkOptions) listen(addr string, proxy bool) (net.Listener, error) {
	if socket, ok := strings.CutPrefix(addr, "unix:"); ok {
		if socket == "" {
			return nil, errors.New("empty Unix socket path")
		}
		return net.Listen("unix", socket)
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	network := "tcp4"
	if o.tcp6 || strings.Contains(host, ":") {
		network = "tcp"
	}
	l, err := net.Listen(network, addr)
	if err != nil || !proxy {
		return l, err
	}
	return &proxyproto.Listener{
		Listener:          l,
		ReadHeaderTimeout: 5 * time.Second,
		ConnPolicy:        func(proxyproto.ConnPolicyOptions) (proxyproto.Policy, error) { return proxyproto.REQUIRE, nil },
	}, nil
}

// checkHealth never opens a data directory, starts workers, or reads server
// access policies. A wildcard binding is probed via the loopback interface.
func (o *options) checkHealth(ctx context.Context) error {
	prefix, err := o.config.HTTP.Prefix()
	if err != nil {
		return err
	}
	target := prefix + "/ready"
	if o.liveness {
		target = prefix + "/health"
	}
	for i, address := range o.addresses {
		secure, err := o.tls.probe(i)
		if err != nil {
			return fmt.Errorf("health probe %d: %w", i+1, err)
		}
		if err := probe(ctx, address, target, secure != nil, secure, o.useProxy(i)); err != nil {
			return fmt.Errorf("health probe %s: %w", address, err)
		}
	}
	return nil
}

func probe(ctx context.Context, addr, target string, tlsEnabled bool, tlsConfig *tls.Config, proxy bool) error {
	scheme := "http"
	if tlsEnabled {
		scheme = "https"
	}
	network, endpoint := "tcp", addr
	if socket, ok := strings.CutPrefix(addr, "unix:"); ok {
		network, endpoint, addr = "unix", socket, "localhost"
	} else {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return err
		}
		if ip := net.ParseIP(host); host == "" || ip.IsUnspecified() {
			host = "127.0.0.1"
			if ip != nil && ip.To4() == nil {
				host = "::1"
			}
		}
		addr = net.JoinHostPort(host, port)
		endpoint = addr
	}
	tr := &http.Transport{DisableKeepAlives: true, TLSClientConfig: tlsConfig,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			conn, err := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, endpoint)
			if err != nil {
				return nil, err
			}
			if proxy {
				_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
				if _, err = io.WriteString(conn, "PROXY UNKNOWN\r\n"); err != nil {
					conn.Close()
					return nil, err
				}
				_ = conn.SetWriteDeadline(time.Time{})
			}
			return conn, nil
		},
	}
	client := &http.Client{Timeout: 3 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+addr+target, nil)
	if err != nil {
		return err
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", target, res.Status)
	}
	return nil
}

type opened struct{}

func (o *options) serve(ctx context.Context, a *app.App, configs []*tls.Config, finishRestore func(context.Context) error) error {
	prefix, err := o.config.HTTP.Prefix()
	if err != nil {
		return err
	}
	reload := make(chan os.Signal, 1)
	signal.Notify(reload, syscall.SIGHUP)
	defer signal.Stop(reload)
	var policyCheck <-chan time.Time
	if o.accessReloadInterval > 0 {
		tick := time.NewTicker(o.accessReloadInterval)
		defer tick.Stop()
		policyCheck = tick.C
	}
	var failed bool
	reloadAccess := func(force bool) {
		if o.accessFile == "" {
			return
		}
		if err := o.access.Reload(); err != nil {
			if force || !failed {
				logging.Errorf("access reload failed, keeping previous policy: %v", err)
			}
			failed = true
		} else {
			if failed || force {
				logging.Infof("access policy reloaded")
			}
			failed = false
		}
	}

	var listeners []net.Listener
	for i, addr := range o.addresses {
		l, err := o.listen(addr, o.useProxy(i))
		if err != nil {
			return err
		}
		defer l.Close()
		listeners = append(listeners, l)
	}
	active, cancel := context.WithCancel(context.Background())
	defer cancel()
	inserts, cancelInserts := context.WithCancel(active)
	defer cancelInserts()
	ready := make(chan struct{})
	if !o.config.DisableInsert {
		syslog, err := o.system.StartWhenReady(active, o.config.Ingest, ready)
		if err != nil {
			return err
		}
		defer syslog.Close()
		for _, l := range syslog {
			logging.Infof("syslog %s %s", l.Addr().Network(), l.Addr())
		}
	}

	failures := make(chan error, len(listeners)+1)
	var gs *grpc.Server
	var gl net.Listener
	if o.grpcAddr != "" && !o.config.DisableInsert {
		gl, err = o.listen(o.grpcAddr, false)
		if err != nil {
			return err
		}
		defer gl.Close()
		maxSize := o.config.Ingest.OTLPRequestLimit()
		opts := []grpc.ServerOption{grpc.ConnectionTimeout(ingest.OTLPConnectionTimeout(o.grace)), grpc.MaxRecvMsgSize(int(maxSize)), grpc.UnaryInterceptor(o.access.UnaryInterceptor())}
		if configs[0] != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(certificates.ForGRPC(configs[0]))))
		}
		gs = grpc.NewServer(opts...)
		o.config.Ingest.RegisterGRPC(gs)
		defer gs.Stop()
	}
	// A failed bind or interrupted startup must leave the next try guarded.
	if finishRestore != nil {
		if err := finishRestore(ctx); err != nil {
			return err
		}
	}
	close(ready)
	if gs != nil {
		go func() { failures <- gs.Serve(gl) }()
		logging.Infof("OTLP gRPC at %s", gl.Addr())
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o.connTimeout > 0 && time.Since(r.Context().Value(opened{}).(time.Time)) >= o.connTimeout {
			w.Header().Set("Connection", "close")
		}
		if o.config.Cluster != nil {
			p := strings.TrimPrefix(r.URL.Path, prefix)
			if app.IsInsertPath(p) || p == "/internal/rpc/insert" || p == "/internal/rpc/insert_strict" {
				writeCtx, cancelWrite := context.WithCancel(r.Context())
				stop := context.AfterFunc(inserts, cancelWrite)
				defer stop()
				defer cancelWrite()
				r = r.WithContext(writeCtx)
			}
		}
		a.ServeHTTP(w, r)
	})
	// ServeTLS initializes protocol state in the HTTP server. Keep both
	// the server and its TLS configuration local to one listening socket.
	servers := make([]*http.Server, len(listeners))
	for i, l := range listeners {
		srv := &http.Server{
			ReadHeaderTimeout: 10 * time.Second, IdleTimeout: o.idleTimeout, MaxHeaderBytes: 128 << 10,
			TLSConfig:   configs[i],
			BaseContext: func(net.Listener) context.Context { return active },
			ConnContext: func(ctx context.Context, _ net.Conn) context.Context {
				return context.WithValue(ctx, opened{}, time.Now())
			},
			Handler: handler,
		}
		servers[i] = srv
		if o.noKeepalive {
			srv.SetKeepAlivesEnabled(false)
		}
		scheme := "http"
		if configs[i] != nil {
			scheme = "https"
		}
		logging.Infof("Open VLogs %s listening at %s://%s%s/", app.Version, scheme, l.Addr(), prefix)
		go func() {
			if configs[i] != nil {
				failures <- srv.ServeTLS(l, "", "")
			} else {
				failures <- srv.Serve(l)
			}
		}()
	}
	closeAll := func() {
		for _, srv := range servers {
			_ = srv.Close()
		}
	}

serve:
	for {
		select {
		case <-policyCheck:
			reloadAccess(false)
		case <-reload:
			reloadAccess(true)
			if err := a.ReloadRules(); err != nil {
				logging.Errorf("rule reload failed: %v", err)
			}
		case err = <-failures:
			if !errors.Is(err, http.ErrServerClosed) {
				closeAll()
				return err
			}
			break serve
		case <-ctx.Done():
			break serve
		}
	}
	a.BeginDrain()
	if o.shutdownDelay > 0 {
		<-time.After(o.shutdownDelay)
	}
	a.StopTails()
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), o.grace)
	defer cancelShutdown()
	deadline := time.AfterFunc(o.grace-min(o.grace/10, 250*time.Millisecond), cancel)
	defer deadline.Stop()
	drain := time.AfterFunc(o.drain, cancelInserts)
	defer drain.Stop()
	var stopped chan struct{}
	if gs != nil {
		stopped = make(chan struct{})
		go func() { gs.GracefulStop(); close(stopped) }()
	}
	// Drain concurrently so every address stops accepting new clients
	// at the same time and all of them share the configured grace period.
	var wg sync.WaitGroup
	drained := make([]error, len(servers))
	for i, srv := range servers {
		wg.Go(func() { drained[i] = srv.Shutdown(shutdown) })
	}
	wg.Wait()
	if err := errors.Join(drained...); err != nil {
		closeAll()
		return err
	}
	if stopped != nil {
		select {
		case <-stopped:
		case <-shutdown.Done():
			gs.Stop()
			return shutdown.Err()
		}
	}
	return nil
}
