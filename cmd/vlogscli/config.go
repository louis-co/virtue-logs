package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/credential"
)

const defaultURL = "http://localhost:9428/select/logsql/query"

type settings struct {
	source, tailURL, hitsURL          string
	query, format, historyFile, pager string
	importHistory                     string
	tail, histogram, wrap, colors     bool
	tcp6                              bool
	highlight                         string
	start, end, since, step, group    string
	limit, buckets, top               int
	tailHistory, delay, refresh       string
	timeout                           time.Duration
	headers                           http.Header
	tls                               tlsSettings
	secrets                           []string
	version                           bool
}

type tlsSettings struct {
	ca, cert, key, name string
	insecure            bool
}

func (c tlsSettings) config() (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: c.name, InsecureSkipVerify: c.insecure}
	if c.ca != "" {
		data, err := os.ReadFile(c.ca)
		if err != nil {
			return nil, fmt.Errorf("read TLS CA: %w", err)
		}
		cfg.RootCAs = x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(data) {
			return nil, errors.New("cannot parse TLS CA bundle")
		}
	}
	if (c.cert == "") != (c.key == "") {
		return nil, errors.New("set both -tlsCertFile and -tlsKeyFile")
	}
	if c.cert != "" {
		pair, err := tls.LoadX509KeyPair(c.cert, c.key)
		if err != nil {
			return nil, fmt.Errorf("load TLS certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

type lookupEnv func(string) (string, bool)

func configure(args []string, lookup lookupEnv, usage io.Writer) (settings, error) {
	var c settings
	var account, project, username, password, bearer string
	var headers []string
	var envEnabled bool
	var prefix string
	f := flag.NewFlagSet("vlogscli", flag.ContinueOnError)
	f.SetOutput(io.Discard) // Never let flag echo a potentially sensitive argument.
	f.StringVar(&c.source, "datasource.url", defaultURL, "LogsQL query endpoint or server base URL")
	f.StringVar(&c.tailURL, "tail.url", "", "live tail endpoint (default derived from query URL)")
	f.StringVar(&c.hitsURL, "hits.url", "", "histogram endpoint (default derived from query URL)")
	f.StringVar(&account, "accountID", "", "tenant account ID")
	f.StringVar(&project, "projectID", "", "tenant project ID")
	f.Func("header", "HTTP header, repeatable, e.g. 'AccountID: 7' or 'X-Key: env:KEY_NAME'", func(s string) error { headers = append(headers, s); return nil })
	f.StringVar(&username, "username", "", "basic authentication user (or env:NAME)")
	f.StringVar(&password, "password", "", "basic authentication via VLOGSCLI_PASSWORD, env:NAME or file:///path")
	f.StringVar(&bearer, "bearerToken", "", "token via VLOGSCLI_BEARER_TOKEN, env:NAME or file:///path")
	f.BoolVar(&c.tcp6, "enableTCP6", true, "allow IPv6 in addition to IPv4 for outbound connections")
	f.StringVar(&c.tls.ca, "tlsCAFile", "", "PEM CA bundle for HTTPS")
	f.StringVar(&c.tls.cert, "tlsCertFile", "", "PEM client certificate for HTTPS")
	f.StringVar(&c.tls.key, "tlsKeyFile", "", "PEM client key for HTTPS")
	f.StringVar(&c.tls.name, "tlsServerName", "", "override HTTPS server name")
	f.BoolVar(&c.tls.insecure, "tlsInsecureSkipVerify", false, "skip TLS certificate checks (unsafe)")
	f.BoolVar(&envEnabled, "envflag.enable", false, "also read flags from the environment")
	f.StringVar(&prefix, "envflag.prefix", "", "prefix for -envflag.enable")
	f.StringVar(&c.historyFile, "historyFile", "open-vlogscli-history", "interactive query history file, empty disables persistence")
	f.StringVar(&c.importHistory, "importVictoriaLogsHistory", "", "import private VictoriaLogs v1.57.0 history into a new -historyFile and exit (command line only)")
	f.StringVar(&c.query, "query", "", "run one LogsQL query and exit")
	f.StringVar(&c.query, "q", "", "alias for -query")
	f.StringVar(&c.format, "format", "", "pretty, json, compact, logfmt or csv (default pretty on terminal, JSON lines in pipelines)")
	f.StringVar(&c.pager, "pager", "auto", "auto, always or never use less interactively")
	f.BoolVar(&c.wrap, "wrap", false, "wrap long lines in the pager")
	f.BoolVar(&c.colors, "colors", false, "allow ANSI SGR colors in compact output")
	f.StringVar(&c.highlight, "highlight", "", "highlight a literal substring in terminal compact or logfmt output")
	f.BoolVar(&c.tail, "tail", false, "stream matching events as they arrive")
	f.StringVar(&c.tailHistory, "tail.startOffset", "", "include this much recent history before tailing, e.g. 10m")
	f.StringVar(&c.delay, "tail.offset", "", "tail delivery delay, e.g. 0s")
	f.StringVar(&c.refresh, "tail.refreshInterval", "", "tail update interval, e.g. 1s")
	f.StringVar(&c.start, "start", "", "start timestamp or relative duration, e.g. 2h")
	f.StringVar(&c.end, "end", "", "exclusive end timestamp")
	f.StringVar(&c.since, "since", "", "lookback duration, e.g. 30m")
	f.IntVar(&c.limit, "limit", 0, "maximum results (0 for unlimited)")
	f.DurationVar(&c.timeout, "timeout", 0, "per-request client timeout (0 for none)")
	f.BoolVar(&c.histogram, "histogram", false, "plot event counts per interval")
	f.StringVar(&c.step, "step", "1m", "histogram counting interval")
	f.StringVar(&c.group, "group", "", "comma-separated histogram grouping fields")
	f.IntVar(&c.top, "top", 5, "maximum named series in a histogram")
	f.IntVar(&c.buckets, "buckets", 24, "maximum displayed time buckets per series")
	f.BoolVar(&c.version, "version", false, "show client version")
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(usage, "Usage: vlogscli [flags] [LogsQL]\nRead queries from stdin or enter interactive mode on a terminal. Type \\? for controls.")
			f.SetOutput(usage)
			f.PrintDefaults()
			return c, flag.ErrHelp
		}
		return c, errors.New("invalid command-line option or value, see -help")
	}
	if c.version {
		return c, nil
	}
	explicit := make(map[string]bool)
	f.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })
	if explicit["q"] {
		explicit["query"] = true
	}
	// Read credentials after flag parsing so they never appear in defaults.
	// Explicit command line values always win, even ID zero or an empty value.
	always := map[string]string{
		"datasource.url": "URL", "accountID": "ACCOUNT_ID", "projectID": "PROJECT_ID",
		"username": "USERNAME", "password": "PASSWORD", "bearerToken": "BEARER_TOKEN", "header": "HEADERS",
	}
	var envErr error
	f.VisitAll(func(fl *flag.Flag) {
		if explicit[fl.Name] || envErr != nil || fl.Name == "q" || fl.Name == "importVictoriaLogsHistory" || strings.HasPrefix(fl.Name, "envflag.") {
			return
		}
		var value string
		var ok bool
		if envEnabled {
			value, ok = lookup(prefix + strings.ReplaceAll(fl.Name, ".", "_"))
		}
		if key := always[fl.Name]; !ok && key != "" {
			value, ok = lookup("VLOGSCLI_" + key)
		}
		if ok && f.Set(fl.Name, value) != nil {
			envErr = fmt.Errorf("invalid environment setting for -%s", fl.Name)
		}
	})
	if envErr != nil {
		return c, envErr
	}
	if f.NArg() > 0 {
		if c.query != "" {
			return c, errors.New("provide a positional query or -query, not both")
		}
		c.query = strings.Join(f.Args(), " ")
	}
	if explicit["importVictoriaLogsHistory"] {
		if c.importHistory == "" || c.importHistory == "-" || c.historyFile == "" || c.historyFile == "-" {
			return c, errors.New("history import needs a source and a new destination file")
		}
		if c.query != "" || explicit["query"] || f.NArg() != 0 || c.tail || c.histogram {
			return c, errors.New("run history import separately from queries")
		}
	}
	c.query = strings.TrimSpace(c.query)
	if c.limit < 0 || c.timeout < 0 || c.top < 1 || c.top > 100 || c.buckets < 1 || c.buckets > 1000 {
		return c, errors.New("invalid limit, timeout, top (1..100) or buckets (1..1000)")
	}
	if c.tail && c.histogram {
		return c, errors.New("choose either -tail or -histogram")
	}
	if c.pager != "auto" && c.pager != "never" && c.pager != "always" {
		return c, errors.New("-pager must be auto, never or always")
	}
	if c.since != "" && (c.start != "" || c.tailHistory != "") {
		return c, errors.New("use -since separately from -start and -tail.startOffset")
	}
	switch strings.ToLower(c.format) {
	case "", "compact", "logfmt", "csv", "pretty":
		c.format = strings.ToLower(c.format)
	case "json", "jsonl", "ndjson", "single":
		c.format = "json"
	case "multiline":
		c.format = "pretty"
	default:
		return c, errors.New("unknown -format, see -help")
	}
	var err error
	if c.headers, c.secrets, err = authHeaders(headers, account, project, username, password, bearer, lookup); err != nil {
		return c, err
	}
	for _, s := range []string{c.source, c.tailURL, c.hitsURL} {
		if s != "" {
			u, err := url.Parse(s)
			if err != nil || u.Host == "" || u.User != nil || u.Fragment != "" || u.Scheme != "https" && u.Scheme != "http" {
				return c, errors.New("expected an HTTP(S) endpoint without inline credentials or fragment")
			}
		}
	}
	if c.source == "" {
		return c, errors.New("missing -datasource.url")
	}
	return c, nil
}

func resolveValue(v string, lookup lookupEnv) (string, error) {
	if name, ok := strings.CutPrefix(v, "env:"); ok {
		value, exists := lookup(name)
		if !exists || value == "" {
			return "", errors.New("a requested credential environment variable is unset")
		}
		return value, nil
	}
	return v, nil
}

func resolveCredential(raw string, lookup lookupEnv) (string, error) {
	path, file := strings.CutPrefix(raw, "file://")
	if !file {
		return resolveValue(raw, lookup)
	}
	if !strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "./") && !strings.HasPrefix(path, "../") {
		return "", errors.New("expected file:///path or file://./path for a local credential")
	}
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		return "", errors.New("expected a regular credential file")
	}
	return (credential.Source{File: path}).Read()
}

func authHeaders(raw []string, account, project, user, password, bearer string, lookup lookupEnv) (http.Header, []string, error) {
	h := make(http.Header)
	var private []string
	for _, line := range raw {
		parts, err := splitHeaders(line)
		if err != nil {
			return nil, nil, err
		}
		for _, part := range parts {
			key, value, ok := strings.Cut(part, ":")
			key, value = strings.TrimSpace(key), strings.TrimSpace(value)
			if !ok || key == "" || !validHeaderKey(key) {
				return nil, nil, errors.New("use -header 'Name: value'")
			}
			if len(value) >= 2 && (value[0] == '"' || value[0] == '\'') && value[len(value)-1] == value[0] {
				value = value[1 : len(value)-1]
			}
			value, err = resolveValue(value, lookup)
			if err != nil {
				return nil, nil, err
			}
			if strings.ContainsAny(value, "\r\n\x00") {
				return nil, nil, errors.New("invalid character in HTTP header")
			}
			key = http.CanonicalHeaderKey(key)
			switch key {
			case "Content-Type", "Content-Length", "Connection", "Host", "Transfer-Encoding", "Trailer", "Accept-Encoding":
				return nil, nil, errors.New("client manages HTTP transport headers")
			case "Accountid", "Projectid":
			default:
				private = append(private, value)
				if key == "Authorization" {
					if _, token, ok := strings.Cut(value, " "); ok {
						private = append(private, token)
					}
				}
			}
			h.Add(key, value)
		}
	}
	for k, v := range map[string]string{"AccountID": account, "ProjectID": project} {
		if v != "" {
			h.Set(k, v)
		}
		if values := h.Values(k); len(values) > 0 {
			if _, err := strconv.ParseUint(values[0], 10, 32); err != nil || len(values) > 1 {
				return nil, nil, fmt.Errorf("expected one unsigned 32-bit %s", k)
			}
		}
	}
	var err error
	user, err = resolveValue(user, lookup)
	if err != nil {
		return nil, nil, err
	}
	for _, p := range []*string{&password, &bearer} {
		*p, err = resolveCredential(*p, lookup)
		if err != nil {
			return nil, nil, err
		}
	}
	if strings.ContainsAny(user, ":\r\n") || strings.ContainsAny(bearer, "\r\n\x00") {
		return nil, nil, errors.New("invalid authentication value")
	}
	for _, v := range []string{password, bearer} {
		if strings.HasPrefix(v, "file://") || strings.HasPrefix(v, "http://") || strings.HasPrefix(v, "https://") {
			return nil, nil, errors.New("remote and nested credential references are unsupported")
		}
	}
	if (user == "") != (password == "") {
		return nil, nil, errors.New("basic authentication requires a username and password")
	}
	if user != "" && bearer != "" || len(h.Values("Authorization")) > 1 || len(h.Values("Authorization")) == 1 && (user != "" || bearer != "") {
		return nil, nil, errors.New("choose one authentication method")
	}
	if bearer != "" {
		h.Set("Authorization", "Bearer "+bearer)
		private = append(private, bearer)
	}
	if user != "" {
		req := &http.Request{Header: h}
		req.SetBasicAuth(user, password)
		private = append(private, password, h.Get("Authorization"))
	}
	return h, private, nil
}

func validHeaderKey(s string) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("!#$%&'*+-.^_`|~", c)) {
			return false
		}
	}
	return true
}

// Commas in quoted text and nested values belong to the header value.
func splitHeaders(s string) ([]string, error) {
	var parts []string
	var quote byte
	start, depth := 0, 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			if c == '\\' {
				i++
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}
		switch c {
		case '"', '\'':
			quote = c
		case '(', '[', '{':
			depth++
		case ')', ']', '}':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, strings.TrimSpace(s[start:i]))
				start = i + 1
			}
		}
		if depth < 0 {
			return nil, errors.New("invalid HTTP header list")
		}
	}
	if quote != 0 || depth != 0 {
		return nil, errors.New("unclosed HTTP header list")
	}
	return append(parts, strings.TrimSpace(s[start:])), nil
}

func (c settings) endpoint(mode operation) (string, error) {
	target := c.source
	explicit := false
	if mode == tail && c.tailURL != "" {
		target, explicit = c.tailURL, true
	}
	if mode == histogram && c.hitsURL != "" {
		target, explicit = c.hitsURL, true
	}
	u, err := url.Parse(target)
	if err != nil {
		return "", errors.New("invalid server URL")
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = "/select/logsql/" + string(mode)
	} else if mode != query && !explicit {
		base, ok := strings.CutSuffix(strings.TrimRight(u.Path, "/"), "/query")
		if !ok {
			return "", fmt.Errorf("cannot derive /%s endpoint, set an explicit URL", mode)
		}
		u.Path = base + "/" + string(mode)
		u.RawPath = ""
	}
	return u.String(), nil
}
