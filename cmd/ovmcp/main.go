// ovmcp runs the read-only Open VLogs Model Context Protocol service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/logmcp"
)

func main() {
	version := flag.Bool("version", false, "print the service version")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "ovmcp reads MCP requests on stdin by default. See docs/integrations/mcp.md for configuration.")
		fmt.Fprintln(os.Stderr, "Set VL_INSTANCE_ENTRYPOINT for the logs URL and VL_DEFAULT_TENANT_ID for account:project.")
		fmt.Fprintln(os.Stderr, "For local Streamable HTTP, set MCP_SERVER_MODE=http, MCP_LISTEN_ADDR and MCP_AUTH_TOKEN.")
		flag.PrintDefaults()
	}
	flag.Parse()
	if *version {
		fmt.Println("ovmcp", buildinfo.Version)
		return
	}
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		fmt.Fprintln(os.Stderr, "ovmcp:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := logmcp.ReadConfig(os.Getenv)
	if err != nil {
		return err
	}
	service, err := logmcp.New(cfg)
	if err != nil {
		return err
	}
	defer service.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.Mode == "stdio" {
		done := make(chan error, 1)
		go func() { done <- service.ServeStdio(ctx, os.Stdin, os.Stdout) }()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	srv := &http.Server{
		Handler:           service.HTTPHandler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 70 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 32 << 10,
		BaseContext:    func(net.Listener) context.Context { return ctx },
	}
	fmt.Fprintf(os.Stderr, "ovmcp listening on http://%s/mcp\n", ln.Addr())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	}
}
