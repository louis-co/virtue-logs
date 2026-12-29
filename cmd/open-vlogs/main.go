// Command open-vlogs serves a log database, storage frontend and embedded explorer.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/retention"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

type options struct {
	networkOptions
	logger                                   logging.Options
	auto                                     autoCertOptions
	cachePercent                             float64
	env                                      bool
	envPrefix                                string
	secret                                   []string
	nodes                                    storageNodes
	disablePublicInsert, disablePublicSelect bool
	config                                   app.Config
	storage                                  store.Options
	system                                   ingest.SystemFlags
	access                                   app.Access
	dir, grpcAddr, accessFile                string
	accessReloadInterval                     time.Duration
	version                                  bool
	tls                                      listenerTLS
}

func columns(dst *[]string) func(string) error {
	return func(s string) error {
		*dst = []string{}
		for name := range strings.SplitSeq(s, ",") {
			if name = strings.TrimSpace(name); name != "" {
				*dst = append(*dst, name)
			}
		}
		return nil
	}
}
func duration(dst *time.Duration) func(string) error {
	return func(s string) error {
		d, err := ql.Duration(s)
		if err != nil {
			return err
		}
		*dst = d
		return nil
	}
}
func size(dst *int64) func(string) error {
	return func(s string) error {
		n, ok := ql.Number(s)
		if !ok || n < 0 || n >= math.MaxInt64 {
			return fmt.Errorf("invalid byte count %q", s)
		}
		*dst = int64(n)
		return nil
	}
}

func (o *options) flags(fs *flag.FlagSet) {
	c := &o.config
	o.nodes.flags(fs, c)
	o.storageIOFlags(fs)
	o.logger.Flags(fs)
	fs.Func("rule", "local vlogs YAML file or glob, repeatable", func(v string) error {
		if v == "" {
			return errors.New("missing rule path")
		}
		c.Rules.Files = append(c.Rules.Files, v)
		return nil
	})
	fs.Func("evaluationInterval", "default rule evaluation interval, default 1m", duration(&c.Rules.Interval))
	fs.Func("rule.lookback", "default rule query duration, defaults to interval", duration(&c.Rules.Lookback))
	fs.Func("rule.evalDelay", "delay for late arriving events", duration(&c.Rules.EvalDelay))
	fs.Func("rule.resendDelay", "interval between repeated notifications, default 1m", duration(&c.Rules.ResendDelay))
	fs.Func("rule.timeout", "timeout per rule evaluation, default 30s", duration(&c.Rules.Timeout))
	fs.StringVar(&c.Rules.NotifierURL, "notifier.url", "", "optional Alertmanager base URL")
	fs.StringVar(&c.Rules.RemoteWriteURL, "remoteWrite.url", "", "optional remote-write receiver for recorded series")
	fs.StringVar(&c.AlertProxy, "vmalert.proxyURL", "", "external vmalert service behind /select/vmalert/")

	c.Ingest = &ingest.Server{}
	c.Search = &search.Server{}
	c.Access = &o.access
	o.access.EndpointKeys = map[string]string{}
	s, q := c.Ingest, c.Search
	o.serviceFlags(fs)
	o.auto.register(fs)
	o.memoryFlags(fs)
	fs.StringVar(&o.grpcAddr, "otlp.grpcListenAddr", "", "optional OTLP gRPC address")
	fs.StringVar(&o.dir, "storageDataPath", "data", "database directory")
	fs.BoolVar(&o.version, "version", false, "print version")
	fs.BoolVar(&c.Demo, "demo", false, "open the UI in a separate, temporary sample workspace")
	fs.BoolVar(&c.DisableSamples, "demo.disable", false, "disable synthetic workspace")
	fs.BoolVar(&c.DisableInsert, "insert.disable", false, "disable public ingestion and internal writes")
	fs.BoolVar(&c.DisableSelect, "select.disable", false, "disable public search, UI and internal queries")
	fs.BoolVar(&o.disablePublicInsert, "insert.disablePublic", false, "disable public ingestion only, keep storage RPCs")
	fs.BoolVar(&o.disablePublicSelect, "select.disablePublic", false, "disable public search and UI only, keep storage RPCs")
	fs.BoolVar(&c.EnableDelete, "delete.enable", false, "enable asynchronous log deletion")
	fs.BoolVar(&c.LogNewStreams, "logNewStreams", false, "log new stream labels")
	fs.BoolVar(&c.LogRows, "logIngestedRows", false, "log ingested rows (may contain private data)")
	fs.IntVar(&s.MaxConcurrent, "maxConcurrentInserts", 0, "hard limit for HTTP and gRPC inserts, default twice available CPUs plus up to 32 small local sync commits")
	fs.Func("insert.maxQueueDuration", "maximum wait for an insert slot, default 1m", duration(&s.MaxQueueDuration))
	fs.IntVar(&s.InternStringMaxLen, "internStringMaxLen", 500, "maximum byte length of strings shared within an ingestion batch")
	fs.DurationVar(&s.InternStringCacheExpireDuration, "internStringCacheExpireDuration", 6*time.Minute, "maximum lifetime of batch-local string caches")
	fs.BoolVar(&s.InternStringDisableCache, "internStringDisableCache", false, "disable batch-local string reuse")
	fs.StringVar(&s.DefaultMsg, "defaultMsgValue", "", "fallback for an empty message")
	fs.IntVar(&s.MaxFields, "insert.maxFieldsPerLine", 1000, "maximum fields per event")
	fs.BoolVar(&s.DropExcessFields, "insert.dropExcessFields", false, "acknowledge over-limit rows as dropped on supported VictoriaLogs HTTP formats")
	fs.Func("insert.maxLineSizeBytes", "maximum line size, default 256KiB", func(v string) error {
		var n int64
		if err := size(&n)(v); err != nil {
			return err
		}
		if n <= 0 || n > 2<<20 {
			return errors.New("expected 1 byte to 2 MiB")
		}
		s.MaxLineBytes = int(n)
		return nil
	})
	fs.Func("insert.maxRequestSize", "maximum buffered payload, default 64MiB", size(&s.MaxRequestBytes))
	fs.StringVar(&s.ElasticVersion, "elasticsearch.version", "8.9.0", "bulk client compatibility version")
	fs.BoolVar(&s.LokiDisableMessageParsing, "loki.disableMessageParsing", false, "keep Loki message text opaque")
	fs.StringVar(&s.LokiMessageFieldsPrefix, "loki.messageFieldsPrefix", "", "prefix applied to parsed fields")
	fs.BoolVar(&o.config.SplunkEnableACK, "splunk.enableACK", false, "require channels and enable Splunk HEC indexer acknowledgments with local durable storage")
	fs.IntVar(&o.config.SplunkAckMaxPending, "splunk.ackMaxPending", 100000, "maximum outstanding Splunk HEC acknowledgments")
	fs.DurationVar(&o.config.SplunkAckTTL, "splunk.ackTTL", 10*time.Minute, "lifetime of Splunk HEC acknowledgment records")
	fs.BoolVar(&s.OpenTelemetryConsistentPrefix, "opentelemetry.consistentPrefix", false, "prefix resource, scope, log and body attributes")
	for name, dst := range map[string]*int64{"nativeinsert": &s.NativeMaxRequestSize, "datadog": &s.DatadogMaxRequestSize, "splunk": &s.SplunkMaxRequestSize, "loki": &s.LokiMaxRequestSize, "opentelemetry": &s.OpenTelemetryMaxRequestSize} {
		fs.Func(name+".maxRequestSize", "per-protocol byte limit", size(dst))
	}
	for name, dst := range map[string]*[]string{
		"datadog.streamFields": &s.DatadogOptions.StreamFields, "datadog.ignoreFields": &s.DatadogOptions.IgnoreFields, "splunk.streamFields": &s.SplunkOptions.StreamFields,
		"splunk.ignoreFields": &s.SplunkOptions.IgnoreFields, "splunk.msgField": &s.SplunkOptions.MsgFields, "splunk.timeField": &s.SplunkOptions.TimeFields,
	} {
		fs.Func(name, "comma-separated list of fields", columns(dst))
	}
	fs.Func("splunk.tenantID", "default account:project", func(v string) error {
		a, b, _ := strings.Cut(v, ":")
		t, err := logdata.ParseTenant(a, b)
		s.SplunkTenant = t
		return err
	})
	fs.Func("splunk.preserveJSONKeys", "subtrees to preserve as JSON", func(v string) error {
		s.SplunkOptions.PreserveJSONKeys = map[string]bool{}
		for key := range strings.SplitSeq(v, ",") {
			s.SplunkOptions.PreserveJSONKeys[key] = true
		}
		return nil
	})
	o.system.Register(fs)
	st := &o.storage
	st.Retention = 7 * 24 * time.Hour
	st.Future = 2 * 24 * time.Hour
	fs.Func("retentionPeriod", "time to retain events, default 7d (bare numbers and M are 31-day months)", retention.Set(&st.Retention))
	fs.Func("futureRetention", "how far ahead timestamps may be, default 2d", duration(&st.Future))
	fs.Func("maxBackfillAge", "optional write age limit", duration(&st.MaxBackfillAge))
	fs.Func("retention.maxDiskSpaceUsageBytes", "soft disk cap in bytes or size units", size(&st.MaxBytes))
	fs.Float64Var(&st.MaxPercent, "retention.maxDiskUsagePercent", 0, "soft partition size limit as a percentage of filesystem capacity")
	fs.Func("storage.minFreeDiskSpaceBytes", "refuse writes below this free space", size(&st.MinFreeBytes))
	fs.Func("snapshotsMaxAge", "snapshot expiration, default 3d, 0 disables expiration", func(raw string) error {
		age, err := ql.Duration(raw)
		if err != nil {
			return err
		}
		if age < 0 {
			return errors.New("snapshot maximum age cannot be negative")
		}
		st.SnapshotsMaxAge, st.SnapshotsMaxAgeSet = age, true
		return nil
	})
	fs.StringVar(&st.Durability, "storage.durability", "sync", "local writes: sync (durable WAL) or buffered (can lose acknowledged rows on crash, disables storage RPC inserts)")
	fs.Func("inmemoryDataFlushInterval", "seal pending batches as immutable columns, default 5s", duration(&st.FlushInterval))
	fs.IntVar(&q.DefaultParallelReaders, "defaultParallelReaders", 0, "parallel block readers per query, default automatic")
	fs.Func("search.maxQueryLen", "query and filter byte limit per parameter, default 16KiB", size(&q.MaxQueryLen))
	fs.DurationVar(&q.LogSlowDuration, "search.logSlowQueryDuration", 5*time.Second, "log slow query timing and row counts without raw queries, zero disables")
	fs.Func("search.maxQueryTimeRange", "maximum accepted query interval", duration(&q.MaxTimeRange))
	fs.Func("search.maxQueryDuration", "maximum query duration, default 30s", duration(&q.MaxDuration))
	fs.IntVar(&q.MaxConcurrent, "search.maxConcurrentRequests", 0, "concurrent query slots, default based on CPUs")
	fs.Func("search.maxQueueDuration", "wait for a query slot, default 10s", duration(&q.MaxQueueDuration))
	fs.Func("search.maxMemoryPerQuery", "memory budget for a blocking stage, default 256MiB", size(&q.MaxMemory))
	fs.BoolVar(&q.AllowPartial, "search.allowPartialResponse", false, "permit incomplete cluster reads")
	fs.StringVar(&o.access.Username, "httpAuth.username", os.Getenv("OPEN_VLOGS_USER"), "administrator username, password from OPEN_VLOGS_PASSWORD")
	fs.StringVar(&o.accessFile, "auth.file", "", "JSON access policy with token_env or token_file credentials")
	fs.DurationVar(&o.accessReloadInterval, "auth.reloadInterval", 0, "reload access policy and token files periodically (0 for SIGHUP and API reloads only)")
	o.access.Password = os.Getenv("OPEN_VLOGS_PASSWORD")
	for key, prefix := range map[string]string{"metricsAuthKey": "/metrics", "flagsAuthKey": "/flags", "forceFlushAuthKey": "/internal/force_flush", "forceMergeAuthKey": "/internal/force_merge", "logNewStreamsAuthKey": "/internal/log_new_streams", "partitionAuthKey": "/internal/partition", "partitionManageAuthKey": "/internal/partition", "deleteAuthKey": "/delete", "pprofAuthKey": "/debug/pprof"} {
		fs.Func(key, "endpoint key via environment name, env:NAME, file:// path or HTTPS reference", func(v string) error {
			// Resolve after parsing. flag.FlagSet includes the supplied
			// argument in callback errors, including a private location.
			o.access.EndpointKeys[prefix] = v
			return nil
		})
	}
	o.tls.register(fs)
}

func (o *options) run(ctx context.Context) (result error) {
	if o.version {
		fmt.Println("open-vlogs", app.Version)
		return nil
	}
	if o.healthcheck {
		return o.checkHealth(ctx)
	}
	if o.config.Demo && o.config.DisableSamples {
		return errors.New("-demo conflicts with -demo.disable")
	}
	if (o.access.Username == "") != (o.access.Password == "") {
		return errors.New("set both OPEN_VLOGS_USER and OPEN_VLOGS_PASSWORD for HTTP basic authentication")
	}
	if o.accessReloadInterval != 0 && (o.accessFile == "" || o.accessReloadInterval < time.Second) {
		return errors.New("-auth.reloadInterval requires -auth.file and an interval of at least 1s")
	}
	if o.accessFile != "" {
		if err := o.access.Load(o.accessFile); err != nil {
			return err
		}
	}
	if (o.config.VictoriaRead || o.config.VictoriaDelete) && !o.access.HasAdministrator() {
		return errors.New("private VictoriaLogs reads and deletions require an authenticated administrator")
	}
	if n := o.config.Ingest.MaxFields; n < 1 || n > 2000 {
		return errors.New("insert.maxFieldsPerLine must be 1 to 2000")
	}
	s, q := o.config.Ingest, o.config.Search
	if q.MaxQueryLen > 1<<20 || q.DefaultParallelReaders < 0 || q.DefaultParallelReaders > 1024 || q.MaxConcurrent < 0 || q.MaxConcurrent > 100000 || s.MaxConcurrent < 0 || s.MaxConcurrent > 100000 || q.MaxQueueDuration < 0 || s.MaxQueueDuration < 0 || q.LogSlowDuration < 0 || q.MaxDuration < 0 || q.MaxTimeRange < 0 {
		return errors.New("invalid query or insertion limits")
	}
	configs, err := o.listenerConfigs()
	if err != nil {
		return err
	}
	var finishRestore func(context.Context) error
	if o.nodes.bridging() {
		bridge, err := o.nodes.openBridge(&o.config)
		if err != nil {
			return err
		}
		defer bridge.Close()
	} else if len(o.nodes.config.Nodes)+len(o.nodes.config.VictoriaLogsInsert) > 0 {
		if o.storage.Durability != "sync" {
			return errors.New("storage.durability is a local server setting and cannot be used with remote storage nodes")
		}
		nodes, err := o.nodes.open()
		if err != nil {
			return err
		}
		defer nodes.Close()
		o.config.Cluster = nodes
		o.config.Search.Source = nodes
	} else {
		db, ready, err := store.OpenForServer(o.dir, o.storage)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, db.Close()) }()
		if db.Buffered() {
			logging.Warnf("buffered local writes enabled: acknowledged data can be lost on a crash before flush, storage RPC inserts are disabled")
		}
		finishRestore = ready
		o.config.DB = db
		o.config.Search.Source = db
	}
	a, err := app.New(o.config)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, a.Close()) }()
	return o.serve(ctx, a, configs, finishRestore)
}

func main() {
	configureHeap()
	var o options
	fs := flag.NewFlagSet("open-vlogs", flag.ExitOnError)
	o.flags(fs)
	if err := o.parse(fs, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
	if err := o.logger.Install(); err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := o.run(ctx); err != nil {
		logging.Fatalf("%v", err)
	}
}
