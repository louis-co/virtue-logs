package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/collector"
	"github.com/louis-co/open-vlogs/internal/credential"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/membudget"
	"github.com/louis-co/open-vlogs/internal/ql"
	"golang.org/x/net/http/httpguts"
)

type options struct {
	grpcAddr, tmp, spool              string
	healthcheck, liveness             bool
	timeout, flushInterval            time.Duration
	shard, pods, version, dropInvalid bool
	block, queues, jsonLine           int
	quarantineBytes                   int64
	system                            ingest.SystemFlags
	server                            ingest.Server
	auth                              collector.Auth
	files, kube                       collector.FileConfig
	pod                               collector.PodConfig
	remote, rules                     indexed
	http                              listenerOptions
	service                           serviceOptions
	memory                            memoryOptions
	disableInsert                     bool
}

// Repeated flags and top-level comma lists are positional. Empty values
// reserve a slot and braces protect commas inside JSON or glob alternatives.
type indexed map[string][]string

func (m indexed) bind(fs *flag.FlagSet, prefix, name, usage string) {
	key := name
	if prefix != "" {
		key = prefix + "." + name
	}
	fs.Func(key, usage, func(raw string) error {
		values, err := ql.Split(raw, ',')
		if err != nil {
			return errors.New("invalid option list")
		}
		for _, item := range values {
			value, err := ql.Unquote(item)
			if err != nil {
				return errors.New("invalid quoted value")
			}
			m[name] = append(m[name], value)
		}
		return nil
	})
}
func (m indexed) get(name string, i int) string {
	if list := m[name]; i < len(list) {
		return list[i]
	}
	return ""
}
func (m indexed) count(primary string) (int, error) {
	count := len(m[primary])
	for k, values := range m {
		if len(values) > count {
			return 0, fmt.Errorf("more %s values than %s values", k, primary)
		}
	}
	return count, nil
}
func byteSize(s string) (int64, error) {
	if s == "" {
		return 0, nil
	}
	n, ok := ql.Number(s)
	if !ok || n < 0 || n >= math.MaxInt64 || n != math.Trunc(n) {
		return 0, errors.New("expected a nonnegative byte count")
	}
	return int64(n), nil
}
func sizeFlag(dst *int) func(string) error {
	return func(s string) error {
		n, err := byteSize(s)
		if err != nil || n > math.MaxInt || n == 0 {
			return errors.New("invalid byte limit")
		}
		*dst = int(n)
		return nil
	}
}
func listFlag(dst *[]string) func(string) error {
	return func(s string) error {
		if *dst == nil {
			*dst = []string{}
		}
		for value := range strings.SplitSeq(s, ",") {
			if v := strings.TrimSpace(value); v != "" {
				*dst = append(*dst, v)
			}
		}
		return nil
	}
}
func tenantID(s string) (logdata.Tenant, error) {
	a, b, _ := strings.Cut(s, ":")
	return logdata.ParseTenant(a, b)
}
func extraFields(s string) (map[string]string, error) {
	if s == "" {
		return nil, nil
	}
	fields, err := logdata.FlattenJSON([]byte(s), nil)
	if err != nil {
		return nil, errors.New("expected JSON object with extra fields")
	}
	return fields, nil
}

func (o *options) flags(fs *flag.FlagSet) {
	o.rules, o.remote = make(indexed), make(indexed)
	o.serviceFlags(fs)
	o.memory.flags(fs)
	fs.StringVar(&o.tmp, "tmpDataPath", "ovagent-data", "parent directory for queue and checkpoints")
	fs.StringVar(&o.spool, "remoteWrite.tmpDataPath", "vlagent-remotewrite-data", "queue directory, relative paths use tmpDataPath")
	fs.BoolVar(&o.shard, "remoteWrite.shardByURL", false, "shard by tenant and stream instead of sending a full copy to each URL")
	fs.BoolVar(&o.dropInvalid, "remoteWrite.dropInvalid", false, "drop and count HTTP 400 and 404 responses instead of retrying")
	fs.DurationVar(&o.flushInterval, "remoteWrite.flushInterval", 0, "coalesce durable packets of one tenant for up to this interval, zero sends immediately")
	fs.IntVar(&o.queues, "remoteWrite.queues", 1, "send workers per URL, more than one allows out-of-order delivery")
	fs.Func("remoteWrite.fileQuarantineMaxBytes", "private native storage for oversized file and pod events, zero disables", func(raw string) error {
		n, err := byteSize(raw)
		if err != nil || raw == "" {
			return errors.New("invalid file quarantine limit")
		}
		o.quarantineBytes = n
		return nil
	})
	fs.Func("remoteWrite.maxJSONLineSize", "encoded JSON bytes per row including newline, default 256KiB, match the smallest receiver", sizeFlag(&o.jsonLine))
	fs.Func("remoteWrite.maxBlockSize", "uncompressed bytes per block, default 8MiB", sizeFlag(&o.block))
	for name, description := range map[string]string{
		"url":                   "HTTP destination, repeat for each receiver. Root URLs use /insert/jsonline",
		"keepPath":              "send JSON lines to the exact root path of a custom receiver",
		"format":                "jsonline (default), or native (automatic for URLs ending in /native)",
		"headers":               "tenant or JSON media headers, for example AccountID:7^^ProjectID:2",
		"headersEnv":            "environment variable containing additional non-reserved headers",
		"maxDiskUsagePerURL":    "compressed queue byte budget per destination, default 256MiB, unlimited disables only the byte limit",
		"overflowPolicy":        "reject (default) or drop-oldest for an optional replica with a positive disk budget",
		"retryMinInterval":      "initial retry interval, default 1s",
		"retryMaxTime":          "maximum retry interval, default 1m",
		"rateLimit":             "optional compressed bytes per second",
		"sendTimeout":           "single request timeout, default 1m",
		"tlsCAFile":             "trusted CA certificate file",
		"tlsCertFile":           "TLS client certificate file",
		"tlsKeyFile":            "TLS client private key file",
		"tlsServerName":         "TLS certificate server name",
		"tlsHandshakeTimeout":   "TLS handshake timeout, default 20s",
		"proxyURL":              "HTTP, HTTPS or SOCKS5 proxy origin without embedded credentials",
		"proxyTLSCAFile":        "trusted CA bundle for an HTTPS proxy",
		"oauth2.tokenUrl":       "client credentials token URL, HTTPS required outside loopback",
		"oauth2.scopes":         "semicolon-separated OAuth2 scopes",
		"oauth2.endpointParams": "JSON object with public audience or resource parameters",
		"oauth2.authStyle":      "client authentication via header (default) or params",
		"oauth2.tlsCAFile":      "trusted CA bundle for the token endpoint",
		"oauth2.tlsServerName":  "TLS certificate server name for the token endpoint",
	} {
		o.remote.bind(fs, "remoteWrite", name, description)
	}
	for _, name := range []string{"oauth2.clientID", "oauth2.clientSecret", "oauth2.endpointParams", "proxyBasicAuth.username", "proxyBasicAuth.password"} {
		if referenceFlag("remoteWrite." + name) {
			o.remote.bind(fs, "remoteWrite", name, "credential reference via env:NAME or file:///path")
		}
		o.remote.bind(fs, "remoteWrite", name+"Env", "environment variable supplying "+name)
		o.remote.bind(fs, "remoteWrite", name+"File", "file supplying "+name)
	}
	for name, secret := range map[string]*collector.Secret{"bearerToken": &o.auth.Bearer, "basicAuth.username": &o.auth.Username, "basicAuth.password": &o.auth.Password} {
		o.remote.bind(fs, "remoteWrite", name, "credential reference via env:NAME or file:///path")
		o.remote.bind(fs, "remoteWrite", name+"Env", "environment variable supplying "+name)
		o.remote.bind(fs, "remoteWrite", name+"File", "file supplying "+name)
		for suffix, dst := range map[string]*string{"Env": &secret.Env, "File": &secret.File} {
			fs.Func("httpAuth."+name+suffix, "credential source for HTTP and gRPC "+name, func(value string) error {
				if value == "" || *secret != (collector.Secret{}) {
					return errors.New("empty or duplicate credential source")
				}
				*dst = value
				return nil
			})
		}
	}
	o.http.register(fs)
	fs.BoolVar(&o.healthcheck, "healthcheck", false, "check the running agent's /ready at httpListenAddr and exit")
	fs.BoolVar(&o.liveness, "healthcheck.liveness", false, "check /health instead of /ready with -healthcheck")
	fs.StringVar(&o.grpcAddr, "otlp.grpcListenAddr", "", "optional OTLP gRPC logs address")
	fs.DurationVar(&o.timeout, "http.maxGracefulShutdownDuration", 15*time.Second, "alias for shutdownTimeout")
	fs.DurationVar(&o.timeout, "shutdownTimeout", 15*time.Second, "maximum graceful shutdown drain time")
	fs.BoolVar(&o.version, "version", false, "print the agent version")
	s := &o.server
	fs.BoolVar(&o.disableInsert, "insert.disable", false, "disable HTTP, gRPC and syslog ingestion, keep local collectors and probes")
	fs.BoolVar(&o.service.disableInternalInsert, "internalinsert.disable", false, "disable the VictoriaLogs v1 internal write and flush endpoints")
	fs.IntVar(&s.MaxConcurrent, "maxConcurrentInserts", 0, "maximum concurrent HTTP and gRPC inserts, default twice the available CPUs")
	fs.DurationVar(&s.MaxQueueDuration, "insert.maxQueueDuration", time.Minute, "maximum wait for a free ingestion slot")
	fs.IntVar(&s.InternStringMaxLen, "internStringMaxLen", 500, "maximum length of strings reused within ingestion batches")
	fs.DurationVar(&s.InternStringCacheExpireDuration, "internStringCacheExpireDuration", 6*time.Minute, "maximum lifetime of batch-local string caches")
	fs.BoolVar(&s.InternStringDisableCache, "internStringDisableCache", false, "disable string reuse within ingestion batches")
	fs.Func("insert.maxLineSizeBytes", "maximum input line, default 256KiB", sizeFlag(&s.MaxLineBytes))
	fs.IntVar(&s.MaxFields, "insert.maxFieldsPerLine", 1000, "maximum fields per event")
	for key, dst := range map[string]*int64{"insert": &s.MaxRequestBytes, "nativeinsert": &s.NativeMaxRequestSize, "internalinsert": &o.service.internalInsertBytes,
		"loki": &s.LokiMaxRequestSize, "opentelemetry": &s.OpenTelemetryMaxRequestSize,
		"datadog": &s.DatadogMaxRequestSize, "splunk": &s.SplunkMaxRequestSize,
	} {
		fs.Func(key+".maxRequestSize", "maximum buffered request size in bytes or units such as MiB", func(v string) error {
			n, err := byteSize(v)
			if err != nil || n <= 0 || n > 1<<30 {
				return errors.New("request limit must be 1 byte to 1 GiB")
			}
			*dst = n
			return nil
		})
	}
	fs.StringVar(&s.DefaultMsg, "defaultMsgValue", "", "message for empty inputs")
	fs.StringVar(&s.ElasticVersion, "elasticsearch.version", "8.9.0", "bulk client compatibility version")
	fs.BoolVar(&s.LokiDisableMessageParsing, "loki.disableMessageParsing", false, "leave Loki content as text")
	fs.StringVar(&s.LokiMessageFieldsPrefix, "loki.messageFieldsPrefix", "", "prefix parsed Loki fields")
	fs.BoolVar(&s.OpenTelemetryConsistentPrefix, "opentelemetry.consistentPrefix", false, "consistently prefix OTLP attributes")
	for name, dst := range map[string]*[]string{
		"datadog.streamFields": &s.DatadogOptions.StreamFields, "datadog.ignoreFields": &s.DatadogOptions.IgnoreFields,
		"splunk.streamFields": &s.SplunkOptions.StreamFields, "splunk.ignoreFields": &s.SplunkOptions.IgnoreFields,
		"splunk.timeField": &s.SplunkOptions.TimeFields, "splunk.msgField": &s.SplunkOptions.MsgFields,
	} {
		fs.Func(name, "comma-separated fields", listFlag(dst))
	}
	fs.Func("splunk.tenantID", "default Splunk account:project", func(raw string) error {
		id, err := tenantID(raw)
		s.SplunkTenant = id
		return err
	})
	fs.Func("splunk.preserveJSONKeys", "subtrees to preserve as JSON", func(raw string) error {
		if s.SplunkOptions.PreserveJSONKeys == nil {
			s.SplunkOptions.PreserveJSONKeys = map[string]bool{}
		}
		for key := range strings.SplitSeq(raw, ",") {
			if name := strings.TrimSpace(key); name != "" {
				s.SplunkOptions.PreserveJSONKeys[name] = true
			}
		}
		return nil
	})
	o.system.Register(fs)
	o.files, o.kube = collector.DefaultFileConfig(), collector.DefaultFileConfig()
	for name, cfg := range map[string]*collector.FileConfig{"fileCollector": &o.files, "kubernetesCollector": &o.kube} {
		prefix := name + "."
		fs.StringVar(&cfg.CheckpointsPath, prefix+"checkpointsPath", "vlagent-"+strings.TrimSuffix(name, "Collector")+"-checkpoints.json", "checkpoint file, relative to tmpDataPath")
		fs.DurationVar(&cfg.RefreshInterval, prefix+"refreshInterval", cfg.RefreshInterval, "discover new files")
		fs.DurationVar(&cfg.PollInterval, prefix+"pollInterval", cfg.PollInterval, "read open files")
		fs.DurationVar(&cfg.RotationWait, prefix+"rotationWait", cfg.RotationWait, "continue reading a renamed handle while idle")
		fs.IntVar(&cfg.MaxFiles, prefix+"maxFiles", cfg.MaxFiles, "maximum open files")
		fs.BoolVar(&cfg.StartAtEnd, prefix+"startAtEnd", false, "skip existing data when a file is first discovered")
		fs.BoolVar(&cfg.SkipExisting, prefix+"skipExisting", false, "skip data only on the first complete discovery with no checkpoint file (conflicts with startAtEnd)")
		fs.StringVar(&cfg.MultilinePattern, prefix+"multiline.startPattern", "", "RE2 expression identifying the start of an event")
		fs.IntVar(&cfg.MultilineMaxLines, prefix+"multiline.maxLines", cfg.MultilineMaxLines, "maximum physical lines in a group")
		fs.Func(prefix+"multiline.maxBytes", "maximum bytes in a group", sizeFlag(&cfg.MultilineMaxBytes))
		fs.DurationVar(&cfg.FlushTimeout, prefix+"multiline.flushTimeout", cfg.FlushTimeout, "idle timeout for pending groups")
		for key, dst := range map[string]*[]string{
			"msgField": &cfg.Options.MsgFields, "timeField": &cfg.Options.TimeFields, "streamFields": &cfg.Options.StreamFields,
			"ignoreFields": &cfg.Options.IgnoreFields, "decolorizeFields": &cfg.Options.DecolorizeFields,
		} {
			fs.Func(prefix+key, "comma-separated field list", listFlag(dst))
		}
	}
	fs.StringVar(&o.files.FileField, "fileCollector.fileField", "file", "path field, empty disables")
	fs.StringVar(&o.files.HostnameField, "fileCollector.hostnameField", "hostname", "host field, empty disables")
	for name, desc := range map[string]string{"glob": "file pattern, repeat to add sources", "excludeGlob": "exclude pattern for the corresponding glob", "extraFields": "additional JSON fields per glob", "tenantID": "account:project per glob"} {
		o.rules.bind(fs, "fileCollector", name, desc)
	}
	o.kube.Rules = []collector.FileRule{{}}
	fs.BoolVar(&o.pods, "kubernetesCollector", false, "read Kubernetes pod logs")
	fs.Func("kubernetesCollector.tenantID", "account:project for pod logs", func(v string) error {
		tenant, err := tenantID(v)
		o.kube.Rules[0].Tenant = tenant
		return err
	})
	fs.Func("kubernetesCollector.extraFields", "JSON fields for pod logs", func(v string) error {
		fields, err := extraFields(v)
		o.kube.Rules[0].ExtraFields = fields
		return err
	})
	p := &o.pod
	fs.StringVar(&p.Root, "kubernetesCollector.logsPath", "/var/log/pods", "mounted node pod log root")
	fs.StringVar(&p.DockerRoot, "kubernetesCollector.dockerRoot", "", "mounted Docker containers directory for validated pod log symlinks (disabled by default)")
	fs.BoolVar(&p.Offline, "kubernetesCollector.offline", false, "derive metadata from paths only, without Kubernetes API access")
	fs.StringVar(&p.ServiceAccountDir, "kubernetesCollector.serviceAccountDir", "", "in-cluster service account mount (default /var/run/secrets/kubernetes.io/serviceaccount)")
	fs.StringVar(&p.APIServer, "kubernetesCollector.apiServer", "", "explicit Kubernetes API origin, overrides in-cluster discovery")
	fs.BoolFunc("kubernetesCollector.watch", "watch pods (default on for automatic in-cluster discovery)", func(v string) error {
		var err error
		p.Watch, err = strconv.ParseBool(v)
		p.WatchSet = true
		return err
	})
	fs.StringVar(&p.NodeName, "kubernetesCollector.nodeName", "", "node name (in-cluster default NODE_NAME or the node hosting the collector pod)")
	fs.StringVar(&p.CAFile, "kubernetesCollector.tlsCAFile", "", "API server CA file")
	fs.StringVar(&p.Bearer.File, "kubernetesCollector.bearerTokenFile", "", "authorized service account token file")
	fs.StringVar(&p.Bearer.Env, "kubernetesCollector.bearerTokenEnv", "", "environment variable supplying service account token")
	fs.StringVar(&p.ExcludeFilter, "kubernetesCollector.excludeFilter", "", "LogsQL filter for excluding pods before opening their files")
	fs.BoolVar(&p.IncludePodLabels, "kubernetesCollector.includePodLabels", true, "attach pod labels")
	fs.BoolVar(&p.IncludePodAnnotations, "kubernetesCollector.includePodAnnotations", false, "attach pod annotations")
	fs.BoolVar(&p.IncludeNodeLabels, "kubernetesCollector.includeNodeLabels", false, "attach node labels")
	fs.BoolVar(&p.IncludeNodeAnnotations, "kubernetesCollector.includeNodeAnnotations", false, "attach node annotations")
	fs.BoolVar(&p.IncludeNamespaceLabels, "kubernetesCollector.includeNamespaceLabels", false, "attach namespace labels")
	fs.BoolVar(&p.IncludeNamespaceAnnotations, "kubernetesCollector.includeNamespaceAnnotations", false, "attach namespace annotations")
}

func resolve(dir, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(dir, path)
}
func addHeaders(headers http.Header, raw string, public bool) error {
	if raw == "" {
		return nil
	}
	for item := range strings.SplitSeq(raw, "^^") {
		k, v, ok := strings.Cut(item, ":")
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if !ok || !httpguts.ValidHeaderFieldName(k) || !httpguts.ValidHeaderFieldValue(v) {
			return errors.New("invalid remote header")
		}
		if public && !strings.EqualFold(k, "accountid") && !strings.EqualFold(k, "projectid") && !(strings.EqualFold(k, "Content-Type") && collector.JSONContentType(v)) {
			return errors.New("only tenant and approved JSON media type headers may be set directly, use remoteWrite.headersEnv for additional headers")
		}
		headers.Add(k, v)
	}
	return nil
}
func (o *options) configuration() (collector.Config, []collector.FileConfig, error) {
	cfg := collector.Config{Dir: resolve(o.tmp, o.spool), Shard: o.shard, MaxBlockBytes: o.block, MaxJSONLineBytes: o.jsonLine, FileQuarantineBytes: o.quarantineBytes, Queues: o.queues, FlushInterval: o.flushInterval}
	if o.quarantineBytes > 0 && o.service.mirrorKey != (collector.Secret{}) {
		return cfg, nil, errors.New("file quarantine cannot be combined with mirror control")
	}
	if o.jsonLine > 16<<20 {
		return cfg, nil, errors.New("remoteWrite.maxJSONLineSize cannot exceed 16 MiB")
	}
	if o.queues < 1 || o.queues > 32 {
		return cfg, nil, errors.New("remoteWrite.queues must be 1 to 32")
	}
	if o.timeout <= 0 || o.tmp == "" || o.spool == "" {
		return cfg, nil, errors.New("require a positive drain timeout and non-empty data directories")
	}
	if o.server.MaxFields < 1 || o.server.MaxFields > 2000 || o.server.MaxLineBytes > 2<<20 || o.server.MaxConcurrent < 0 || o.server.MaxConcurrent > 100000 || o.server.MaxQueueDuration <= 0 || o.server.InternStringMaxLen <= 0 || o.server.InternStringCacheExpireDuration <= 0 {
		return cfg, nil, errors.New("invalid ingestion limits")
	}
	if o.disableInsert && o.grpcAddr != "" {
		return cfg, nil, errors.New("insert.disable conflicts with otlp.grpcListenAddr")
	}
	if o.files.SkipExisting && o.files.StartAtEnd {
		return cfg, nil, errors.New("fileCollector.skipExisting conflicts with fileCollector.startAtEnd")
	}
	if o.kube.SkipExisting && o.kube.StartAtEnd {
		return cfg, nil, errors.New("kubernetesCollector.skipExisting conflicts with kubernetesCollector.startAtEnd")
	}
	if err := o.http.validate(false); err != nil {
		return cfg, nil, err
	}
	n, err := o.remote.count("url")
	if err != nil {
		return cfg, nil, err
	}
	if n == 0 {
		return cfg, nil, errors.New("at least one -remoteWrite.url is required")
	}
	for i := range n {
		get := func(name string) string { return o.remote.get(name, i) }
		if format := get("format"); format != "" && format != "jsonline" && format != "native" {
			return cfg, nil, errors.New("expected remoteWrite.format=jsonline or native")
		}
		ref := func(name string) collector.Secret {
			return collector.Secret{Env: get(name + "Env"), File: get(name + "File")}
		}
		d := collector.Destination{
			OverflowPolicy: get("overflowPolicy"), URL: get("url"), Format: get("format"), Headers: make(http.Header), DropInvalid: o.dropInvalid,
			Bearer: ref("bearerToken"), Username: ref("basicAuth.username"), Password: ref("basicAuth.password"),
			CertFile: get("tlsCertFile"), KeyFile: get("tlsKeyFile"), CAFile: get("tlsCAFile"), ServerName: get("tlsServerName"),
			ProxyURL: get("proxyURL"), ProxyCAFile: get("proxyTLSCAFile"),
			ProxyUsername: ref("proxyBasicAuth.username"), ProxyPassword: ref("proxyBasicAuth.password"),
			OAuth2: collector.OAuth2Config{
				ClientID: ref("oauth2.clientID"), ClientSecret: ref("oauth2.clientSecret"), EndpointParams: ref("oauth2.endpointParams"),
				TokenURL: get("oauth2.tokenUrl"), Scopes: get("oauth2.scopes"), PublicParams: get("oauth2.endpointParams"),
				AuthStyle: get("oauth2.authStyle"), CAFile: get("oauth2.tlsCAFile"), ServerName: get("oauth2.tlsServerName"),
			},
		}
		for name, dst := range map[string]*collector.Secret{
			"bearerToken": &d.Bearer, "basicAuth.username": &d.Username, "basicAuth.password": &d.Password,
			"oauth2.clientID": &d.OAuth2.ClientID, "oauth2.clientSecret": &d.OAuth2.ClientSecret,
		} {
			if raw := get(name); raw != "" {
				if *dst != (collector.Secret{}) {
					return cfg, nil, fmt.Errorf("duplicate remoteWrite.%s credential", name)
				}
				value, err := secretRef(raw)
				if err != nil {
					return cfg, nil, err
				}
				*dst = value
			}
		}
		for _, dst := range []*string{&d.URL, &d.ProxyURL, &d.OAuth2.TokenURL} {
			if strings.HasPrefix(*dst, "env:") {
				source, err := credential.Value(*dst)
				if err != nil {
					return cfg, nil, err
				}
				if *dst, err = source.Read(); err != nil {
					return cfg, nil, err
				}
			}
		}
		if value := get("keepPath"); value != "" {
			var err error
			d.KeepPath, err = strconv.ParseBool(value)
			if err != nil {
				return cfg, nil, errors.New("invalid remoteWrite.keepPath boolean")
			}
		}
		if err := addHeaders(d.Headers, get("headers"), true); err != nil {
			return cfg, nil, err
		}
		if key := get("headersEnv"); key != "" {
			value := os.Getenv(key)
			if value == "" {
				return cfg, nil, errors.New("empty remote headers environment variable")
			}
			if err := addHeaders(d.Headers, value, false); err != nil {
				return cfg, nil, err
			}
		}
		for key, dst := range map[string]*int64{"maxDiskUsagePerURL": &d.MaxDiskBytes, "rateLimit": &d.RateLimit} {
			if key == "maxDiskUsagePerURL" && get(key) == "unlimited" {
				d.UnlimitedDiskBytes = true
				continue
			}
			n, err := byteSize(get(key))
			if err != nil {
				return cfg, nil, fmt.Errorf("remoteWrite.%s: %w", key, err)
			}
			*dst = n
		}
		for key, dst := range map[string]*time.Duration{"retryMaxTime": &d.RetryMax, "retryMinInterval": &d.RetryMin, "sendTimeout": &d.Timeout, "tlsHandshakeTimeout": &d.TLSHandshakeTimeout} {
			if raw := get(key); raw != "" {
				value, err := ql.Duration(raw)
				if err != nil || value <= 0 {
					return cfg, nil, fmt.Errorf("invalid remoteWrite.%s", key)
				}
				*dst = value
			}
		}
		cfg.Destinations = append(cfg.Destinations, d)
	}
	if err := cfg.ValidateOverflow(); err != nil {
		return cfg, nil, err
	}
	n, err = o.rules.count("glob")
	if err != nil {
		return cfg, nil, err
	}
	var inputs []collector.FileConfig
	if n > 0 {
		files := o.files
		files.CheckpointsPath = resolve(o.tmp, files.CheckpointsPath)
		for i := range n {
			tenant, err := tenantID(o.rules.get("tenantID", i))
			if err != nil {
				return cfg, nil, err
			}
			extra, err := extraFields(o.rules.get("extraFields", i))
			if err != nil {
				return cfg, nil, err
			}
			files.Rules = append(files.Rules, collector.FileRule{Glob: o.rules.get("glob", i), ExcludeGlob: o.rules.get("excludeGlob", i), Tenant: tenant, ExtraFields: extra})
		}
		inputs = append(inputs, files)
	}
	if o.pods {
		kube := o.kube
		kube.CheckpointsPath = resolve(o.tmp, kube.CheckpointsPath)
		kube.Pod = &o.pod
		inputs = append(inputs, kube)
	}
	if err := o.configureMemory(membudget.AvailableRAM(), len(inputs)); err != nil {
		return cfg, nil, err
	}
	return cfg, inputs, nil
}
