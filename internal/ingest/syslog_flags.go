package ingest

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// SystemFlags binds the journald and syslog command-line options. Use a
// separate value per FlagSet. Register before parsing and Start before serving.
type SystemFlags struct {
	journal        JournalConfig
	zone           string
	tcp, udp, unix syslogFlags
}

func (f *SystemFlags) Register(fs *flag.FlagSet) {
	fs.StringVar(&f.journal.TimeField, "journald.timeField", "__REALTIME_TIMESTAMP", "journal timestamp field, in microseconds")
	fs.BoolVar(&f.journal.IncludeEntryMetadata, "journald.includeEntryMetadata", false, "retain journal fields beginning with __")
	fs.BoolVar(&f.journal.UseRemoteIP, "journald.useRemoteIP", false, "record the direct journal peer IP")
	fs.Func("journald.tenantID", "default journal account:project", func(v string) error {
		t, err := syslogTenant(v)
		f.journal.Tenant = t
		return err
	})
	fs.Func("journald.streamFields", "journal stream labels", syslogListFlag(&f.journal.StreamFields))
	fs.Func("journald.ignoreFields", "journal fields to discard", syslogListFlag(&f.journal.IgnoreFields))
	fs.StringVar(&f.zone, "syslog.timezone", "Local", "IANA timezone for RFC 3164 timestamps")
	for _, group := range []*syslogFlags{&f.tcp, &f.udp, &f.unix} {
		group.args = make(map[string][]string)
	}
	f.tcp.register(fs, "tcp")
	f.udp.register(fs, "udp")
	f.unix.register(fs, "unix")
}

// SyslogListeners contains the sockets opened by SystemFlags.Start.
type SyslogListeners []*SyslogListener

func (ls SyslogListeners) Close() error {
	var err error
	for _, l := range ls {
		err = errors.Join(err, l.Close())
	}
	return err
}

func (f *SystemFlags) Start(ctx context.Context, s *Server) (SyslogListeners, error) {
	return f.StartWhenReady(ctx, s, nil)
}

// StartWhenReady binds the sockets immediately. A non-nil ready channel
// delays reading from them until startup commits or the listeners close.
func (f *SystemFlags) StartWhenReady(ctx context.Context, s *Server, ready <-chan struct{}) (SyslogListeners, error) {
	zone, err := time.LoadLocation(f.zone)
	if err != nil {
		return nil, fmt.Errorf("syslog.timezone: %w", err)
	}
	var configs []SyslogConfig
	for _, group := range []*syslogFlags{&f.tcp, &f.udp, &f.unix} {
		addrs := group.args["listenAddr"]
		for name, values := range group.args {
			if len(values) > len(addrs) {
				return nil, fmt.Errorf("more syslog.%s values than %s listen addresses", name, group.network)
			}
		}
		for i, addr := range addrs {
			cfg, err := group.config(i)
			if err != nil {
				return nil, fmt.Errorf("syslog %s listener %d: %w", group.network, i+1, err)
			}
			cfg.Addr, cfg.Timezone = addr, zone
			configs = append(configs, cfg)
		}
	}
	s.Journal = f.journal
	var out SyslogListeners
	for _, cfg := range configs {
		l, err := s.listenSyslog(ctx, cfg, ready)
		if err != nil {
			_ = out.Close()
			return nil, err
		}
		out = append(out, l)
	}
	return out, nil
}

type syslogFlags struct {
	network string
	args    map[string][]string
}

func (g *syslogFlags) register(fs *flag.FlagSet, network string) {
	g.network = network
	suffix := "." + network
	add := func(key string, desc string, split, boolean bool) {
		name := "syslog." + key
		if !strings.HasPrefix(key, "tls") && !strings.HasPrefix(key, "mtls") {
			name += suffix
		}
		if boolean {
			fs.BoolFunc(name, desc, func(v string) error {
				for part := range strings.SplitSeq(v, ",") {
					part = strings.TrimSpace(part)
					if part == "" {
						part = "false"
					}
					ok, err := strconv.ParseBool(part)
					if err != nil {
						return err
					}
					g.args[key] = append(g.args[key], strconv.FormatBool(ok))
				}
				return nil
			})
			return
		}
		fs.Func(name, desc, func(v string) error {
			if split {
				for part := range strings.SplitSeq(v, ",") {
					g.args[key] = append(g.args[key], strings.TrimSpace(part))
				}
			} else {
				g.args[key] = append(g.args[key], v)
			}
			return nil
		})
	}
	add("listenAddr", "syslog listen address or Unix socket path, repeat per listener", true, false)
	add("tenantID", "destination account:project", true, false)
	add("compressMethod", "none, zstd, gzip or deflate", true, false)
	add("streamFields", "stream field names as CSV or a JSON array", false, false)
	add("ignoreFields", "discard fields by name or prefix*", false, false)
	add("decolorizeFields", "strip ANSI escapes from these fields", false, false)
	add("extraFields", "add fields from a JSON object", false, false)
	add("useLocalTimestamp", "use receipt time and retain the original timestamp", false, true)
	add("useRemoteIP", "record the direct peer IP", false, true)
	if network == "tcp" {
		add("tls", "require TLS on this TCP listener", false, true)
		add("tlsCertFile", "server certificate PEM file", false, false)
		add("tlsKeyFile", "server private key PEM file", false, false)
		add("tlsMinVersion", "minimum TLS version, default TLS13", false, false)
		add("tlsCipherSuites", "TLS 1.2 cipher suites, as CSV or JSON array", false, false)
		add("mtls", "require and verify client certificates", false, true)
		add("mtlsCAFile", "client CA PEM bundle, defaults to system trust roots", false, false)
	}
}

func (g *syslogFlags) config(i int) (SyslogConfig, error) {
	get := func(name string) string {
		if i < len(g.args[name]) {
			return g.args[name][i]
		}
		return ""
	}
	cfg := SyslogConfig{
		Network:           g.network,
		Compression:       get("compressMethod"),
		UseLocalTimestamp: get("useLocalTimestamp") == "true",
		UseRemoteIP:       get("useRemoteIP") == "true",
	}
	var err error
	cfg.Tenant, err = syslogTenant(get("tenantID"))
	if err != nil {
		return cfg, err
	}
	for k, dst := range map[string]*[]string{
		"streamFields":     &cfg.Options.StreamFields,
		"ignoreFields":     &cfg.Options.IgnoreFields,
		"decolorizeFields": &cfg.Options.DecolorizeFields,
	} {
		if v := get(k); v != "" {
			if err := syslogListFlag(dst)(v); err != nil {
				return cfg, fmt.Errorf("%s: %w", k, err)
			}
		}
	}
	if v := get("extraFields"); v != "" {
		cfg.Options.ExtraFields, err = logdata.FlattenJSON([]byte(v), nil)
		if err != nil {
			return cfg, fmt.Errorf("extraFields: %w", err)
		}
	}
	if get("tls") == "true" {
		cfg.TLS, err = syslogTLS(get)
	} else if get("mtls") == "true" || get("tlsCertFile") != "" || get("tlsKeyFile") != "" || get("mtlsCAFile") != "" {
		return cfg, fmt.Errorf("TLS credentials require -syslog.tls")
	}
	return cfg, err
}

func syslogTenant(s string) (logdata.Tenant, error) {
	account, project, colon := strings.Cut(s, ":")
	if colon && (account == "" || project == "") {
		return logdata.Tenant{}, errors.New("expected account:project")
	}
	return logdata.ParseTenant(account, project)
}

func syslogListFlag(dst *[]string) func(string) error {
	return func(v string) error {
		v = strings.TrimSpace(v)
		var values []string
		if strings.HasPrefix(v, "[") {
			if err := json.Unmarshal([]byte(v), &values); err != nil {
				return err
			}
		} else {
			for item := range strings.SplitSeq(v, ",") {
				if name := strings.TrimSpace(item); name != "" {
					values = append(values, name)
				}
			}
		}
		if *dst == nil {
			*dst = values
		} else {
			*dst = append(*dst, values...)
		}
		return nil
	}
}

// syslogTLS re-reads the key pair and client CA bundle on new handshakes,
// at most once per second. A failed reload never downgrades authentication.
func syslogTLS(get func(string) string) (*tls.Config, error) {
	version := get("tlsMinVersion")
	versions := map[string]uint16{"": tls.VersionTLS13, "TLS13": tls.VersionTLS13, "TLS12": tls.VersionTLS12, "TLS11": tls.VersionTLS11, "TLS10": tls.VersionTLS10}
	base := &tls.Config{MinVersion: versions[version]}
	if base.MinVersion == 0 {
		return nil, fmt.Errorf("unknown syslog TLS version %q", version)
	}
	if suites := get("tlsCipherSuites"); suites != "" {
		var names []string
		if err := syslogListFlag(&names)(suites); err != nil {
			return nil, err
		}
		for _, name := range names {
			var id uint16
			for _, suite := range tls.CipherSuites() {
				if suite.Name == name && suite.SupportedVersions[0] <= tls.VersionTLS12 {
					id = suite.ID
					break
				}
			}
			if id == 0 {
				return nil, fmt.Errorf("unsupported configurable cipher suite %q", name)
			}
			base.CipherSuites = append(base.CipherSuites, id)
		}
	}
	cert, key, ca := get("tlsCertFile"), get("tlsKeyFile"), get("mtlsCAFile")
	if cert == "" || key == "" {
		return nil, errors.New("-syslog.tls requires -syslog.tlsCertFile and -syslog.tlsKeyFile")
	}
	if get("mtls") == "true" {
		base.ClientAuth = tls.RequireAndVerifyClientCert
	} else if ca != "" {
		return nil, errors.New("-syslog.mtlsCAFile requires -syslog.mtls")
	}
	load := func() (*tls.Config, error) {
		pair, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			return nil, err
		}
		c := base.Clone()
		c.Certificates = []tls.Certificate{pair}
		if ca != "" {
			pemData, err := os.ReadFile(ca)
			if err != nil {
				return nil, err
			}
			c.ClientCAs = x509.NewCertPool()
			if !c.ClientCAs.AppendCertsFromPEM(pemData) {
				return nil, errors.New("no valid certificates in -syslog.mtlsCAFile")
			}
		}
		return c, nil
	}
	active, err := load()
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	loaded := time.Now()
	entry := base.Clone()
	entry.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(loaded) >= time.Second {
			active, err = load()
			loaded = time.Now()
		}
		return active, err
	}
	return entry, nil
}
