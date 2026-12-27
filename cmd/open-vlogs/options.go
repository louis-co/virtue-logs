package main

import (
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/credential"
)

const defaultAddress = "127.0.0.1:9428"

type proxyList []bool

func (*proxyList) IsBoolFlag() bool { return true }
func (list *proxyList) String() string {
	if list == nil {
		return ""
	}
	var parts []string
	for _, b := range *list {
		parts = append(parts, strconv.FormatBool(b))
	}
	return strings.Join(parts, ",")
}
func (list *proxyList) Set(v string) error {
	for field := range strings.SplitSeq(v, ",") {
		field = strings.TrimSpace(field)
		if field == "" {
			*list = append(*list, false)
			continue
		}
		b, err := strconv.ParseBool(field)
		if err != nil {
			return err
		}
		*list = append(*list, b)
	}
	return nil
}

type networkOptions struct {
	addresses                                             []string
	proxy                                                 proxyList
	ciphers                                               []string
	noKeepalive, tcp6, healthcheck, liveness, omitHost    bool
	idleTimeout, connTimeout, shutdownDelay, grace, drain time.Duration
}

func listOption(dst *[]string) func(string) error {
	return func(v string) error {
		for field := range strings.SplitSeq(v, ",") {
			field = strings.TrimSpace(field)
			if field == "" {
				return errors.New("empty item in list")
			}
			*dst = append(*dst, field)
		}
		return nil
	}
}

func (o *options) serviceFlags(fs *flag.FlagSet) {
	fs.Func("httpAuth.password", "administrator password via env:NAME, file:// path or HTTPS reference", func(v string) error {
		o.access.Password = v
		return nil
	})
	m := &o.config.Metrics
	fs.BoolVar(&m.ExposeMetadata, "metrics.exposeMetadata", false, "include Prometheus HELP and TYPE directives in scrapes and pushes")
	fs.BoolVar(&m.DisableCompression, "pushmetrics.disableCompression", false, "disable gzip for outgoing metrics POST requests")
	fs.DurationVar(&m.Interval, "pushmetrics.interval", 10*time.Second, "interval between metric exports")
	fs.Func("pushmetrics.url", "optional metrics receiver URL or env:NAME, repeat for multiple destinations", func(v string) error { m.URLs = append(m.URLs, v); return nil })
	fs.Func("pushmetrics.extraLabel", "add a label to pushed samples, repeatable name=\"value\"", func(v string) error { m.ExtraLabels = append(m.ExtraLabels, v); return nil })
	fs.Func("pushmetrics.header", "outgoing request header, use Name:env:VARIABLE for private values", func(v string) error { m.Headers = append(m.Headers, v); return nil })
	h := &o.config.HTTP
	fs.BoolVar(&o.env, "envflag.enable", false, "also read unspecified flags from the environment")
	fs.StringVar(&o.envPrefix, "envflag.prefix", "", "prefix for environment flags")
	fs.Func("secret.flags", "additional flag names to redact from diagnostics", listOption(&o.secret))
	fs.Func("httpListenAddr", "HTTP address or unix:/path, comma separated or repeatable, default "+defaultAddress, listOption(&o.addresses))
	fs.Var(&o.proxy, "httpListenAddr.useProxyProtocol", "require PROXY v1 or v2 headers from a trusted upstream, one boolean per listener")
	fs.BoolVar(&o.tcp6, "enableTCP6", false, "listen on both IP families for wildcard addresses")
	fs.BoolVar(&o.healthcheck, "healthcheck", false, "probe the running server's /ready endpoint and exit")
	fs.BoolVar(&o.liveness, "healthcheck.liveness", false, "check /health instead of /ready with -healthcheck")
	fs.StringVar(&h.PathPrefix, "http.pathPrefix", "", "mount every HTTP endpoint under this absolute path")
	fs.StringVar(&h.CORSOrigin, "http.corsOrigin", "", "allow cross-origin browser queries from this origin, or * for all")
	fs.BoolVar(&h.DisableCORS, "http.disableCORS", false, "override cross-origin query access")
	fs.BoolVar(&h.DisableCompression, "http.disableResponseCompression", false, "disable automatic HTTP gzip responses")
	fs.BoolVar(&o.noKeepalive, "http.disableKeepAlive", false, "disable HTTP keep-alive")
	fs.DurationVar(&o.idleTimeout, "http.idleConnTimeout", time.Minute, "idle client connection timeout")
	fs.DurationVar(&o.connTimeout, "http.connTimeout", 2*time.Minute, "retire keep-alive connections after this age, zero disables")
	fs.DurationVar(&o.grace, "http.maxGracefulShutdownDuration", 7*time.Second, "time for in-flight requests to complete")
	fs.DurationVar(&o.shutdownDelay, "http.shutdownDelay", 0, "drain traffic after marking readiness as unhealthy")
	fs.DurationVar(&o.drain, "insert.drainTimeout", 5*time.Second, "maximum time to finish pending cluster writes during shutdown")
	fs.BoolVar(&o.omitHost, "http.header.disableServerHostname", true, "omit X-Server-Hostname responses")
	fs.StringVar(&h.CSP, "http.header.csp", "", "Content-Security-Policy override")
	fs.StringVar(&h.FrameOptions, "http.header.frameOptions", "", "X-Frame-Options response header")
	fs.StringVar(&h.HSTS, "http.header.hsts", "", "Strict-Transport-Security response header")
	fs.Func("tlsCipherSuites", "allow listed TLS 1.2 cipher suite names, comma-separated", listOption(&o.ciphers))
	fs.BoolVar(&h.Profiling, "pprof", false, "enable administrator Go profiling endpoints under /debug/pprof/")
}

// parse collects explicitly configured flags, including the size/duration
// callbacks which flag.Func cannot stringify. Configuration from environment
// variables has lower priority than all command line arguments.
func (o *options) parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	values := map[string][]string{}
	for i := 0; i < len(args); i++ {
		name, val, has := strings.Cut(strings.TrimLeft(args[i], "-"), "=")
		f := fs.Lookup(name)
		if f == nil {
			continue
		}
		if !has {
			if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
				val = "true"
			} else {
				i++
				val = args[i]
			}
		}
		values[name] = append(values[name], val)
	}
	if o.env {
		var first error
		prefix := o.envPrefix
		// Both partition names configure one credential. Neither
		// environment alias may override an explicit command-line flag.
		partitionSet := len(values["partitionAuthKey"])+len(values["partitionManageAuthKey"]) > 0
		fs.VisitAll(func(f *flag.Flag) {
			if _, explicit := values[f.Name]; explicit || first != nil || strings.HasPrefix(f.Name, "envflag.") {
				return
			}
			if partitionSet && (f.Name == "partitionAuthKey" || f.Name == "partitionManageAuthKey") {
				return
			}
			env := prefix + strings.ReplaceAll(f.Name, ".", "_")
			if value, set := os.LookupEnv(env); set {
				if err := fs.Set(f.Name, value); err != nil {
					first = fmt.Errorf("invalid value in environment flag %s", env)
					return
				}
				values[f.Name] = []string{value}
			}
		})
		if first != nil {
			return first
		}
	}
	if _, explicit := values["httpAuth.password"]; explicit {
		value, err := credential.ReadFlag(o.access.Password, false)
		if err != nil {
			return errors.New("missing or invalid HTTP administrator password")
		}
		o.access.Password = value
	}
	for prefix, raw := range o.access.EndpointKeys {
		value, err := credential.ReadFlag(raw, true)
		if err != nil {
			return errors.New("missing or invalid HTTP endpoint credential")
		}
		o.access.EndpointKeys[prefix] = value
	}
	o.config.Flags = map[string]string{}
	for key, vals := range values {
		if slices.Contains(o.secret, key) || key == "pushmetrics.header" || key == "pushmetrics.url" || strings.HasPrefix(key, "storageNode.username") ||
			strings.Contains(strings.ToLower(key), "password") || strings.Contains(strings.ToLower(key), "token") || strings.HasSuffix(key, "AuthKey") {
			o.config.Flags[key] = "<redacted>"
			continue
		}
		o.config.Flags[key] = strings.Join(vals, ",")
	}
	o.config.DisableRPCInsert = o.config.DisableRPCInsert || o.config.DisableInsert
	o.config.DisableRPCSelect = o.config.DisableRPCSelect || o.config.DisableSelect
	o.config.DisableInsert = o.config.DisableInsert || o.disablePublicInsert
	// Require the full -select.disable before merging the public-only switch.
	if err := o.nodes.validateVictoriaInsert(&o.config); err != nil {
		return err
	}
	o.config.DisableSelect = o.config.DisableSelect || o.disablePublicSelect
	o.config.HTTP.ServerHostname = !o.omitHost
	o.config.HTTP.Profiling = o.config.HTTP.Profiling || o.access.EndpointKeys["/debug/pprof"] != ""
	if len(o.addresses) == 0 {
		o.addresses = []string{defaultAddress}
	}
	if len(o.proxy) > len(o.addresses) {
		return errors.New("more PROXY settings than HTTP listeners")
	}
	if err := o.validateTLSLayout(); err != nil {
		return err
	}
	privateVL := o.config.VictoriaRead || o.config.VictoriaDelete
	if o.config.VictoriaRead && o.config.DisableRPCSelect {
		return errors.New("-internalselect.victoriaLogs requires enabled internal search")
	}
	if o.config.VictoriaDelete && !o.config.EnableRPCDelete {
		return errors.New("-internaldelete.victoriaLogs requires -internaldelete.enable")
	}
	if privateVL {
		if o.nodes.bridging() || len(o.nodes.config.Nodes)+len(o.nodes.config.VictoriaLogsInsert) != 0 {
			return errors.New("private VictoriaLogs reads and deletions require local storage")
		}
		if o.accessFile == "" && (o.access.Username == "" || o.access.Password == "") {
			return errors.New("private VictoriaLogs reads and deletions require -auth.file or HTTP administrator credentials")
		}
	}
	for i, addr := range o.addresses {
		if o.config.VictoriaDelete && o.useProxy(i) {
			return errors.New("-internaldelete.victoriaLogs requires a direct connection without PROXY protocol")
		}
		encrypted := position(o.tls.enabled, i)
		if privateVL && !encrypted && !privateAddress(addr) {
			return errors.New("private VictoriaLogs reads and deletions require TLS on every non-loopback TCP listener")
		}
		if strings.HasPrefix(addr, "unix:") && (encrypted || o.useProxy(i)) {
			return errors.New("TLS and PROXY protocol require TCP HTTP listeners")
		}
	}
	if o.grace <= 0 || o.drain < 0 || o.idleTimeout < 0 || o.connTimeout < 0 || o.shutdownDelay < 0 {
		return errors.New("invalid HTTP timeout or shutdown delay")
	}
	if s := o.config.Ingest; s.InternStringMaxLen <= 0 || s.InternStringCacheExpireDuration <= 0 {
		return errors.New("internStringMaxLen and internStringCacheExpireDuration must be positive, use -internStringDisableCache to opt out")
	}
	if o.config.Metrics.Interval < time.Millisecond {
		return errors.New("pushmetrics.interval must be at least 1ms")
	}
	if o.config.RPCMaxInsertBytes < 1 || o.config.RPCConcurrency < 1 || o.config.RPCConcurrency > 8192 || o.nodes.config.InsertConcurrency < 1 || o.nodes.config.InsertConcurrency > 8192 {
		return errors.New("internal insert size must be positive and cluster concurrency must be 1 to 8192")
	}
	// An explicitly configured miss threshold applies to all columns.
	_, uniform := values["blockcache.missesBeforeCaching"]
	o.storage.CacheSmallDictionaries = !uniform
	return o.configureMemory()
}

func (o *networkOptions) useProxy(i int) bool {
	return len(o.proxy) == 1 && o.proxy[0] || i < len(o.proxy) && o.proxy[i]
}

func cipherSuiteIDs(names []string) ([]uint16, error) {
	var ids []uint16
	for _, name := range names {
		valid := false
		for _, cs := range tls.CipherSuites() {
			if cs.Name == name && slices.Contains(cs.SupportedVersions, tls.VersionTLS12) {
				ids = append(ids, cs.ID)
				valid = true
				break
			}
		}
		if !valid {
			return nil, fmt.Errorf("unsupported TLS 1.2 cipher suite %q", name)
		}
	}
	return ids, nil
}
