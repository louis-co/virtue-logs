// Command ovagent collects log files and relays log ingestion protocols.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/collector"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logging"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type addresses struct {
	HTTP, GRPC string
	Listeners  []string
	Syslog     []net.Addr
}

func (o *options) run(ctx context.Context, started func(addresses)) error {
	if o.version {
		fmt.Println("ovagent", buildinfo.Version)
		return nil
	}
	if o.healthcheck {
		if err := o.http.validate(true); err != nil {
			return err
		}
		return o.http.checkHealth(ctx, o.liveness)
	}
	cfg, inputs, err := o.configuration()
	if err != nil {
		return err
	}
	relay, err := o.service.relay(o.auth, o.disableInsert, o.http.disableCompression)
	if err != nil {
		return err
	}
	// Each server owns its TLS configuration. net/http prepares ALPN
	// in place, so the gRPC listener has an independent h2-only loader.
	var grpcTLS *tls.Config
	if o.grpcAddr != "" {
		grpcTLS, err = o.http.tlsConfig(0, true)
		if err != nil {
			return err
		}
	}
	// A separate cleartext listener must not expose a TLS deployment.
	localOnly := o.auth.Configured() || slices.Contains(o.http.tls, true)
	var servers []*http.Server
	var bound addresses
	var httpListeners []net.Listener
	for i, addr := range o.http.listeners() {
		tlsConfig, err := o.http.tlsConfig(i, false)
		if err != nil {
			return err
		}
		l, err := o.http.listenHTTP(addr, i, (localOnly || relay.HasEndpointKeys()) && tlsConfig == nil)
		if err != nil {
			return err
		}
		defer l.Close()
		httpListeners = append(httpListeners, l)
		srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, IdleTimeout: o.http.idleTimeout, TLSConfig: tlsConfig, ConnContext: connectionTime}
		if o.http.disableKeepAlive {
			srv.SetKeepAlivesEnabled(false)
		}
		servers = append(servers, srv)
		addr = l.Addr().String()
		if l.Addr().Network() == "unix" {
			addr = "unix:" + addr
		}
		bound.Listeners = append(bound.Listeners, addr)
		if i == 0 {
			bound.HTTP = addr
		}
	}
	var grpcListener net.Listener
	if o.grpcAddr != "" {
		grpcListener, err = o.http.listenTCP(o.grpcAddr, localOnly && grpcTLS == nil)
		if err != nil {
			return err
		}
		defer grpcListener.Close()
		bound.GRPC = grpcListener.Addr().String()
	}
	q, err := relay.Open(cfg, o.auth)
	if err != nil {
		return err
	}
	// An early initialization error still releases queue and checkpoint
	// locks. The normal path below uses a bounded graceful drain first.
	immediate, stop := context.WithCancel(context.Background())
	stop()
	defer q.Shutdown(immediate)
	q.BindIngest(&o.server)
	var files []*collector.Files
	for _, input := range inputs {
		input.Relay = q
		input.StatusChange = func(source, hint string) {
			if hint == "" {
				logging.Infof("%s collector resumed", source)
			} else {
				logging.Warnf("%s collector paused, %s", source, hint)
			}
		}
		f, err := collector.NewFiles(input, &o.server)
		if err != nil {
			return err
		}
		defer f.Shutdown(immediate)
		files = append(files, f)
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var listeners ingest.SyslogListeners
	if !o.disableInsert {
		listeners, err = o.system.Start(runCtx, &o.server)
		if err != nil {
			return err
		}
	}
	defer listeners.Close()
	for _, l := range listeners {
		bound.Syslog = append(bound.Syslog, l.Addr())
	}
	handler, err := relay.Handler(q, &o.server, o.auth, files...)
	if err != nil {
		return err
	}
	handler = o.http.wrap(handler)
	failures := make(chan error, len(httpListeners)+1)
	var services sync.WaitGroup
	if relay.Pusher != nil {
		services.Go(func() {
			relay.Pusher.Run(runCtx, func(extra []string) []byte { return relay.Report(q, &o.server, extra, files...) })
		})
	}
	for i, httpListener := range httpListeners {
		srv := servers[i]
		srv.Handler = handler
		services.Go(func() {
			var err error
			if srv.TLSConfig != nil {
				err = srv.ServeTLS(httpListener, "", "")
			} else {
				err = srv.Serve(httpListener)
			}
			if !errors.Is(err, http.ErrServerClosed) {
				failures <- err
			}
		})
	}
	var rpc *grpc.Server
	if grpcListener != nil {
		maxSize := o.server.OTLPRequestLimit()
		opts := []grpc.ServerOption{grpc.ConnectionTimeout(ingest.OTLPConnectionTimeout(o.timeout)), grpc.MaxRecvMsgSize(int(maxSize)), grpc.UnaryInterceptor(o.auth.UnaryInterceptor())}
		if grpcTLS != nil {
			opts = append(opts, grpc.Creds(credentials.NewTLS(grpcTLS)))
		}
		rpc = grpc.NewServer(opts...)
		o.server.RegisterGRPC(rpc)
		services.Go(func() {
			if err := rpc.Serve(grpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				failures <- err
			}
		})
	}
	for _, f := range files {
		services.Go(func() { f.Run(runCtx) })
	}
	if started != nil {
		started(bound)
	}
	select {
	case <-ctx.Done():
		o.http.draining.Store(true)
		if o.http.shutdownDelay > 0 {
			select {
			case <-time.After(o.http.shutdownDelay):
			case err = <-failures:
			}
		}
	case err = <-failures:
	}
	cancel()
	drain, release := context.WithTimeout(context.Background(), o.timeout)
	defer release()
	err = errors.Join(err, listeners.Close())
	for _, srv := range servers {
		services.Go(func() {
			if e := srv.Shutdown(drain); e != nil {
				_ = srv.Close()
			}
		})
	}
	if rpc != nil {
		done := make(chan struct{})
		go func() { rpc.GracefulStop(); close(done) }()
		select {
		case <-drain.Done():
			rpc.Stop()
			<-done
		case <-done:
		}
	}
	services.Wait()
	for _, f := range files {
		if e := f.Shutdown(drain); e != nil && !errors.Is(e, collector.ErrFull) && !errors.Is(e, context.DeadlineExceeded) {
			err = errors.Join(err, e)
		}
	}
	// A timeout joined with a publication or cleanup failure is fatal.
	if e := q.Shutdown(drain); e == context.DeadlineExceeded {
		logging.Warnf("drain deadline reached, unacknowledged batches remain on disk")
	} else {
		err = errors.Join(err, e)
	}
	return err
}

func main() {
	var o options
	fs := flag.NewFlagSet("ovagent", flag.ContinueOnError)
	o.flags(fs)
	if err := o.parse(fs, os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := o.service.logger.Install(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := o.run(ctx, func(a addresses) {
		if len(a.Listeners) == 0 {
			logging.Infof("ovagent started with HTTP disabled")
		}
		for _, addr := range a.Listeners {
			logging.Infof("ovagent HTTP listening on %s", o.service.address("httpListenAddr", addr))
		}
		if a.GRPC != "" {
			logging.Infof("OTLP gRPC listening on %s", o.service.address("otlp.grpcListenAddr", a.GRPC))
		}
		for _, addr := range a.Syslog {
			logging.Infof("syslog %s listening on %s", addr.Network(), o.service.address("syslog.listenAddr."+addr.Network(), addr.String()))
		}
	}); err != nil {
		if len(o.service.secret) != 0 {
			logging.Fatalf("agent failed, configuration details hidden by redaction settings")
		}
		logging.Fatalf("%v", err)
	}
}
