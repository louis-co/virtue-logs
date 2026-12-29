// Package app composes the public protocol, query, administrative and UI routes.
package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/louis-co/open-vlogs/internal/alertrules"
	"github.com/louis-co/open-vlogs/internal/buildinfo"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/demo"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/metrics"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/webui"
)

var Version = buildinfo.Version

type Config struct {
	SplunkEnableACK                                                  bool
	SplunkAckMaxPending                                              int
	SplunkAckTTL                                                     time.Duration
	Metrics                                                          metrics.Options
	HTTP                                                             HTTPOptions
	Rules                                                            alertrules.Config
	AlertProxy                                                       string
	Cluster                                                          *cluster.Client
	DisableRPCInsert, DisableRPCSelect, EnableRPCDelete              bool
	VictoriaRead, VictoriaDelete                                     bool
	RPCConcurrency                                                   int
	RPCMaxInsertBytes                                                int64
	DB                                                               *store.DB
	Ingest                                                           *ingest.Server
	Search                                                           *search.Server
	DisableInsert, DisableSelect, EnableDelete, Demo, DisableSamples bool
	Access                                                           *Access
	Flags                                                            map[string]string
	LogNewStreams, LogRows                                           bool
	ExtraRoutes                                                      func(*http.ServeMux)
}

type App struct {
	push         *metrics.Pusher
	httpStats    metrics.HTTP
	draining     atomic.Bool
	tails        context.Context
	cancelTails  context.CancelFunc
	rules        *alertrules.Engine
	cfg          Config
	mux          *http.ServeMux
	handler      http.Handler
	sample       demo.Workspace
	sampleMux    *http.ServeMux
	sampleSearch search.Server
	sampleMu     sync.Mutex
	ctx          context.Context
	cancel       context.CancelFunc
	start        time.Time
	wg           sync.WaitGroup
	mu           sync.Mutex
	tracking     atomic.Int64
	deletes      deletion.Backend
	newStreams   map[string]bool
}

// ValidateVictoriaInsert checks both command-line and embedded frontend roles.
func (cfg Config) ValidateVictoriaInsert() error {
	if !cfg.DisableSelect || !cfg.DisableRPCSelect || cfg.EnableDelete || cfg.EnableRPCDelete ||
		cfg.Demo || cfg.AlertProxy != "" || len(cfg.Rules.Files) != 0 || cfg.SplunkEnableACK {
		return errors.New("-insert.victoriaLogs requires -select.disable and cannot use deletion, demo, alerting or Splunk ACK")
	}
	if cfg.DisableInsert && cfg.DisableRPCInsert {
		return errors.New("-insert.victoriaLogs requires public or internal insertion")
	}
	if cfg.Search != nil && cfg.Search.Source != nil && cfg.Search.Source != cfg.Cluster ||
		cfg.Ingest != nil && (cfg.Ingest.Write != nil || cfg.Ingest.WriteStrict != nil || cfg.Ingest.WritePacked != nil || cfg.Ingest.SplunkACK != nil) {
		return errors.New("VictoriaLogs insert frontend cannot use another source or sink")
	}
	return nil
}

func New(cfg Config) (*App, error) {
	if a := cfg.Access; a != nil && (a.Username == "") != (a.Password == "") {
		return nil, errors.New("HTTP Basic authentication requires both a username and a password")
	}
	if cfg.VictoriaDelete {
		if !cfg.EnableRPCDelete || cfg.DB == nil || cfg.Cluster != nil || cfg.Search != nil && cfg.Search.Source != nil && cfg.Search.Source != cfg.DB {
			return nil, errors.New("VictoriaLogs private deletion requires local storage and enabled internal deletion")
		}
		if !cfg.Access.HasAdministrator() {
			return nil, errors.New("VictoriaLogs private deletion requires an authenticated administrator")
		}
	}
	if cfg.VictoriaRead {
		if cfg.DisableRPCSelect || cfg.DB == nil || cfg.Cluster != nil || cfg.Search != nil && cfg.Search.Source != nil && cfg.Search.Source != cfg.DB {
			return nil, errors.New("VictoriaLogs private reads require local storage and enabled internal search")
		}
		if !cfg.Access.HasAdministrator() {
			return nil, errors.New("VictoriaLogs private reads require an authenticated administrator")
		}
	}
	if cfg.Cluster != nil && cfg.Cluster.VictoriaLogsInsertOnly() {
		if err := cfg.ValidateVictoriaInsert(); err != nil {
			return nil, err
		}
		cfg.DisableSamples = true
	}
	if cfg.DB != nil && cfg.Cluster != nil {
		return nil, errors.New("choose local storage or a storage cluster")
	}
	if cfg.DB == nil && cfg.Cluster == nil && (cfg.Search == nil || cfg.Search.Source == nil) {
		return nil, errors.New("missing storage or search backend")
	}
	if cfg.Search == nil {
		cfg.Search = &search.Server{}
	}
	if cfg.Search.Source == nil {
		if cfg.Cluster != nil {
			cfg.Search.Source = cfg.Cluster
		} else {
			cfg.Search.Source = cfg.DB
		}
	}
	if cfg.Ingest == nil {
		cfg.Ingest = &ingest.Server{}
	}
	if cfg.SplunkEnableACK && (cfg.DB == nil || cfg.DB.Buffered() || cfg.DisableInsert || cfg.Ingest.Write != nil || cfg.Ingest.SplunkACK != nil) {
		return nil, errors.New("Splunk acknowledgments require synced local storage and enabled inserts")
	}
	localWriter := cfg.Ingest.Write == nil && cfg.DB != nil
	if cfg.Ingest.Write == nil {
		if cfg.Cluster != nil {
			cfg.Ingest.Write = cfg.Cluster.Write
			if !cfg.Cluster.VictoriaLogsInsertOnly() {
				cfg.Ingest.WriteStrict = cfg.Cluster.WriteStrict
			}
		} else if cfg.DB != nil {
			cfg.Ingest.Write = cfg.DB.Write
			cfg.Ingest.WriteStrict = cfg.DB.WriteStrict
		}
	}
	if cfg.DB != nil && cfg.DB.Buffered() {
		cfg.Ingest.WriteStrict = nil
	}
	push, err := metrics.NewPusher(cfg.Metrics)
	if err != nil {
		return nil, err
	}
	a := &App{cfg: cfg, push: push, mux: http.NewServeMux(), start: time.Now(), newStreams: map[string]bool{}}
	a.ctx, a.cancel = context.WithCancel(context.Background())
	a.tails, a.cancelTails = context.WithCancel(a.ctx)
	handler, err := a.httpHandler()
	if err != nil {
		a.cancel()
		return nil, err
	}
	a.handler = handler
	if !cfg.DisableInsert {
		if cfg.Ingest.Write == nil {
			a.cancel()
			return nil, errors.New("no ingestion sink configured")
		}
		track := func() bool {
			until := a.tracking.Load()
			return cfg.LogRows || cfg.LogNewStreams || (until != 0 && until > time.Now().Unix())
		}
		if localWriter && cfg.Ingest.WritePacked == nil {
			if cfg.Cluster == nil && !cfg.DB.Buffered() {
				cfg.Ingest.EnableSmallCommits()
			}
			cfg.Ingest.WritePacked = func(ctx context.Context, t logdata.Tenant, p *logdata.PackedRows) error {
				err := cfg.DB.WritePacked(ctx, t, p)
				if err == nil && track() {
					a.logRows(t, p.Expand(t))
				}
				return err
			}
		}
		wrap := func(sink ingest.Sink) ingest.Sink {
			return func(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
				err := sink(ctx, t, rows)
				if err == nil && track() {
					a.logRows(t, rows)
				}
				return err
			}
		}
		cfg.Ingest.Write = wrap(cfg.Ingest.Write)
		if cfg.Ingest.WriteStrict != nil {
			cfg.Ingest.WriteStrict = wrap(cfg.Ingest.WriteStrict)
		}
		if cfg.SplunkEnableACK {
			cfg.Ingest.SplunkACK, err = ingest.NewSplunkACK(wrap(cfg.DB.WriteStrict), cfg.SplunkAckMaxPending, cfg.SplunkAckTTL)
			if err != nil {
				a.cancel()
				return nil, err
			}
		}
		if cfg.Ingest.Debug == nil {
			cfg.Ingest.Debug = func(t logdata.Tenant, r logdata.Row) {
				b, _ := json.Marshal(r.Fields)
				logging.Infof("debug input tenant=%s %s", t, b)
			}
		}
		cfg.Ingest.RegisterJSON(a.mux)
		cfg.Ingest.RegisterTelemetry(a.mux)
		cfg.Ingest.RegisterJournal(a.mux)
		cfg.Ingest.RegisterNative(a.mux)
		var localBounds func() (int64, int64)
		if cfg.DB != nil {
			localBounds = cfg.DB.IngestBounds
		}
		a.mux.HandleFunc("POST /api/ingest/preview/{source}", cfg.Ingest.PreviewHandler(localBounds))
		a.mux.HandleFunc("/insert/ready", func(w http.ResponseWriter, r *http.Request) {
			if cfg.DB != nil && cfg.DB.ReadOnly() {
				http.Error(w, "low disk space", 503)
				return
			}
			sendJSON(w, map[string]string{"status": "ok"})
		})
	}
	if !cfg.DisableSelect {
		cfg.Search.Register(a.mux)
		a.mux.HandleFunc("POST /api/query/translate", a.translate)
		// Clients such as the VictoriaLogs Grafana plugin use this field for
		// protocol capability checks. Always expose our actual product and build.
		a.mux.HandleFunc("GET /select/buildinfo", func(w http.ResponseWriter, r *http.Request) {
			sendJSON(w, map[string]any{"status": "success", "data": map[string]string{
				"version": "v1.57.0", "product": "Open VLogs", "buildVersion": Version,
			}})
		})
		webui.Register(a.mux, cfg.Demo)
	}
	a.mux.HandleFunc("/ping", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for _, endpoint := range []string{"/health", "/ready", "/-/ready"} {
		a.mux.HandleFunc(endpoint, func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "OK") })
	}
	a.mux.HandleFunc("GET /api/workspace", a.workspace)
	if cfg.Cluster != nil {
		a.mux.HandleFunc("POST /api/cluster/probe", func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			err := cfg.Cluster.Probe(ctx)
			sendJSON(w, map[string]any{"ok": err == nil, "nodes": cfg.Cluster.Nodes()})
		})
	}
	a.mux.HandleFunc("GET /metrics", a.metrics)
	a.mux.HandleFunc("GET /flags", a.flags)
	if cfg.EnableDelete || cfg.EnableRPCDelete {
		if err := a.openDeletes(); err != nil {
			a.cancel()
			return nil, err
		}
	}
	if cfg.DB != nil || cfg.Cluster != nil {
		a.adminRoutes()
		a.rpcRoutes()
	}
	a.accessRoutes()
	if err := a.rulesRoutes(); err != nil {
		a.cancel()
		return nil, err
	}
	if cfg.ExtraRoutes != nil {
		cfg.ExtraRoutes(a.mux)
	}
	// Start replay only after all startup checks and route registration.
	if q, ok := a.deletes.(*deletion.Queue); ok {
		a.wg.Go(func() { q.Run(a.ctx) })
	}
	if a.rules != nil {
		a.rules.Start(a.ctx)
	}
	if a.push != nil {
		a.wg.Go(func() { a.push.Run(a.ctx, a.collect) })
	}
	return a, nil
}
func (a *App) Close() error {
	a.cancel()
	a.wg.Wait()
	if a.rules != nil {
		_ = a.rules.Close()
	}
	var deleteErr error
	if q, ok := a.deletes.(*deletion.Queue); ok {
		deleteErr = q.Err()
	}
	return errors.Join(deleteErr, a.sample.Close())
}
func (a *App) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.handler.ServeHTTP(w, r) }

func (a *App) route(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		if !a.cfg.DisableInsert && ingest.SplunkProbe(w, r) {
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if a.cfg.Access != nil {
		var ok bool
		if r, ok = a.cfg.Access.authorize(w, r); !ok {
			return
		}
		if id, _ := r.Context().Value(identityKey{}).(*Identity); id != nil && id.grant != nil {
			ctx, release := id.grant.bind(r.Context())
			if release == nil {
				http.Error(w, "authentication required", http.StatusUnauthorized)
				return
			}
			defer release()
			r = r.WithContext(ctx)
		}
	}
	if a.cfg.DB != nil && a.cfg.DB.Buffered() {
		w.Header().Set("X-Open-VLogs-Durability", "buffered")
	}
	if workspace := r.Header.Get("X-Open-VLogs-Workspace"); workspace != "" {
		// A stale sample tab must never fall through to a real tenant.
		if workspace != "sample" || a.cfg.DisableSelect || a.cfg.DisableSamples || !strings.HasPrefix(r.URL.Path, "/select/logsql/") {
			http.Error(w, "unsupported workspace or operation", http.StatusBadRequest)
			return
		}
		mux, err := a.samples()
		if err != nil {
			http.Error(w, "cannot open sample workspace", 503)
			return
		}
		r = r.Clone(r.Context())
		logdata.Tenant{}.SetHeaders(r.Header)
		w.Header().Set("X-Open-VLogs-Workspace", "sample")
		mux.ServeHTTP(w, r)
		if enc, ok := w.(*responseWriter); ok {
			enc.route = "/sample"
		}
		return
	}
	a.mux.ServeHTTP(w, r)
	if enc, ok := w.(*responseWriter); ok {
		enc.route = r.Pattern
	}
}
func (a *App) samples() (*http.ServeMux, error) {
	a.sampleMu.Lock()
	defer a.sampleMu.Unlock()
	db, err := a.sample.Open()
	if err != nil {
		return nil, err
	}
	if a.sampleMux == nil {
		a.sampleMux = http.NewServeMux()
		s := &a.sampleSearch
		s.Source = db
		s.MaxMemory = 64 << 20
		s.MaxConcurrent = 8
		s.SharedMemory = a.cfg.Search.MemoryPool()
		s.Register(a.sampleMux)
	}
	return a.sampleMux, nil
}
func sendJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func (a *App) logRows(t logdata.Tenant, rows []logdata.Row) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, r := range rows {
		if a.cfg.LogRows {
			b, _ := json.Marshal(r.Fields)
			logging.Infof("ingested tenant=%s %s", t, b)
		}
		if a.cfg.LogNewStreams || a.tracking.Load() > time.Now().Unix() {
			key := r.Fields["_stream_id"] + time.Unix(0, r.Time).UTC().Format("20060102")
			if len(a.newStreams) > 100000 {
				clear(a.newStreams)
			}
			if !a.newStreams[key] {
				a.newStreams[key] = true
				logging.Infof("new stream tenant=%s %q", t, r.Fields["_stream"])
			}
		}
	}
}

func (a *App) workspace(w http.ResponseWriter, r *http.Request) {
	settings := map[string]any{"version": Version, "sample": !a.cfg.DisableSamples, "insert": !a.cfg.DisableInsert, "select": !a.cfg.DisableSelect, "delete": a.cfg.EnableDelete}
	if a.cfg.Access == nil || a.cfg.Access.isAdmin(r) {
		settings["rules"] = a.rules != nil
		settings["alertProxy"] = a.cfg.AlertProxy != ""
		settings["uptime_seconds"] = int64(time.Since(a.start).Seconds())
		if a.cfg.DB != nil {
			settings["storage"] = a.cfg.DB.Status()
		}
		if a.cfg.Cluster != nil {
			settings["nodes"] = a.cfg.Cluster.Nodes()
		}
		settings["sources"] = a.cfg.Ingest.Metrics()
		settings["requests"] = a.cfg.Search.Requests.Load()
		settings["active"] = a.cfg.Search.Active.Load()
		settings["admin"] = true
	} else {
		settings["admin"] = false
		if id, ok := r.Context().Value(identityKey{}).(*Identity); ok {
			settings["insert"] = id.Write && !a.cfg.DisableInsert
			settings["delete"] = false
		}
		if id, err := logdata.TenantFromHeader(r.Header); err == nil {
			settings["tenant"] = id
		}
	}
	sendJSON(w, settings)
}
func (a *App) flags(w http.ResponseWriter, r *http.Request) {
	var keys []string
	for k := range a.cfg.Flags {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, k := range keys {
		value := a.cfg.Flags[k]
		for _, secret := range []string{"password", "secret", "token", "authkey", "keyfile", "extrafields", "pushmetrics.header", "pushmetrics.url"} {
			if strings.Contains(strings.ToLower(k), secret) {
				value = "<redacted>"
				break
			}
		}
		fmt.Fprintf(w, "-%s=%s\n", k, strconv.Quote(value))
	}
}

func (a *App) rpcRoutes() {
	c := a.cfg
	s := &cluster.Server{MaxConcurrent: c.RPCConcurrency, MaxInsertBytes: c.RPCMaxInsertBytes}
	// Storage peers count a success towards the replication requirement.
	// A local RAM buffer cannot provide that guarantee.
	if !c.DisableRPCInsert && (c.DB == nil || !c.DB.Buffered()) {
		s.Write = c.Ingest.Write
		s.WriteStrict = c.Ingest.WriteStrict
		if c.Cluster != nil {
			s.Flush = c.Cluster.Flush
		} else {
			s.Flush = func(context.Context) error { return c.DB.Flush() }
			s.ReadOnly = func() bool { return c.DB.ReadOnly() }
		}
		s.VictoriaInsert = c.Ingest.VictoriaInsert(c.RPCMaxInsertBytes, s.Flush)
	}
	if !c.DisableRPCSelect {
		if c.Cluster != nil {
			s.Reader = c.Cluster
		} else {
			s.Reader = c.DB
		}
	}
	if c.EnableRPCDelete {
		s.Deletes = a.deletes
		if c.Cluster != nil {
			s.Delete = c.Cluster.Delete
		} else {
			s.Delete = cluster.DeleteLocal(c.DB)
		}
	}
	// A scoped identity or an endpoint key cannot authorize a private
	// request. The frontend chooses the storage tenant in its body.
	authorize := func(r *http.Request) bool {
		if !c.Access.enabled() || !c.Access.isAdmin(r) {
			return false
		}
		id := c.Access.identity(r)
		return id != nil && id.Admin
	}
	if c.VictoriaRead {
		s.VictoriaDiscovery = cluster.RegisterVictoriaRead(a.mux, c.DB, authorize)
	}
	if c.VictoriaDelete {
		s.VictoriaDelete = cluster.NewVictoriaDelete(c.DB, authorize)
	}
	s.Register(a.mux)
}
