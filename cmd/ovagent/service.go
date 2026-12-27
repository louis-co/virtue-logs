package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/collector"
	"github.com/louis-co/open-vlogs/internal/credential"
	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/metrics"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type serviceOptions struct {
	disableInternalInsert                       bool
	internalInsertBytes                         int64
	logger                                      logging.Options
	metrics                                     metrics.Options
	flags                                       map[string]string
	env                                         bool
	prefix                                      string
	secret                                      []string
	showURL                                     bool
	metricsKey, flagsKey, profileKey, mirrorKey collector.Secret
}

func (s *serviceOptions) relay(auth collector.Auth, noInsert, noCompress bool) (collector.RelayOptions, error) {
	o := collector.RelayOptions{
		DisableInternalInsert: s.disableInternalInsert, InternalInsertBytes: s.internalInsertBytes,
		DisableInsert: noInsert, Flags: s.flags, MetricsKey: s.metricsKey, FlagsKey: s.flagsKey, ProfileKey: s.profileKey, MirrorKey: s.mirrorKey,
		ExposeMetadata: s.metrics.ExposeMetadata, DisableCompression: noCompress,
		ShowURL: s.showURL && !slices.Contains(s.secret, "remoteWrite.url"), HTTP: &metrics.HTTP{},
	}
	if err := o.Validate(auth); err != nil {
		return o, err
	}
	if s.metrics.Interval < time.Millisecond {
		return o, errors.New("pushmetrics.interval must be at least 1ms")
	}
	var err error
	o.Pusher, err = metrics.NewPusher(s.metrics)
	return o, err
}

func (o *options) serviceFlags(fs *flag.FlagSet) {
	s := &o.service
	s.logger.Flags(fs)
	fs.BoolVar(&s.env, "envflag.enable", false, "read unset flags from the environment and expand %{NAME} placeholders")
	fs.StringVar(&s.prefix, "envflag.prefix", "", "prefix for environment flag names")
	fs.Func("secret.flags", "additional comma-separated flag names to redact", listFlag(&s.secret))
	fs.BoolVar(&s.showURL, "remoteWrite.showURL", false, "include destination origins in metrics, never paths or queries")
	for name, dst := range map[string]*collector.Secret{
		"httpAuth.username": &o.auth.Username, "httpAuth.password": &o.auth.Password,
		"metricsAuthKey": &s.metricsKey, "flagsAuthKey": &s.flagsKey, "pprofAuthKey": &s.profileKey, "mirrorAuthKey": &s.mirrorKey,
	} {
		fs.Func(name, "credential reference via env:NAME or file:///path", func(value string) error {
			if *dst != (collector.Secret{}) {
				return errors.New("duplicate credential source")
			}
			ref, err := secretRef(value)
			if err == nil {
				*dst = ref
			}
			return err
		})
	}
	m := &s.metrics
	fs.BoolVar(&m.ExposeMetadata, "metrics.exposeMetadata", false, "include Prometheus HELP and TYPE metadata")
	fs.BoolVar(&m.DisableCompression, "pushmetrics.disableCompression", false, "send uncompressed Prometheus text")
	fs.DurationVar(&m.Interval, "pushmetrics.interval", 10*time.Second, "interval between Prometheus text pushes")
	for name, dst := range map[string]*[]string{"url": &m.URLs, "header": &m.Headers, "extraLabel": &m.ExtraLabels} {
		fs.Func("pushmetrics."+name, "repeatable metrics push "+name, func(v string) error {
			items, err := ql.Split(v, ',')
			if err != nil {
				return errors.New("invalid list")
			}
			for _, item := range items {
				item = strings.TrimSpace(item)
				if item == "" {
					return errors.New("empty list item")
				}
				if name == "extraLabel" {
					key, _, _ := strings.Cut(item, "=")
					if key == "url" || key == "source" || key == "status_code" {
						return errors.New("reserved label name")
					}
				}
				*dst = append(*dst, item)
			}
			return nil
		})
	}
}

func secretRef(raw string) (collector.Secret, error) {
	if strings.HasPrefix(raw, "env:") {
		ref, err := credential.Value(raw)
		if err == nil && ref.Env != "" {
			return collector.Secret{Env: ref.Env}, nil
		}
	}
	if file, ok := strings.CutPrefix(raw, "file://"); ok && file != "" && !strings.ContainsAny(file, "\x00\r\n") {
		return collector.Secret{File: file}, nil
	}
	return collector.Secret{}, errors.New("expected an env:NAME or file:// credential reference")
}

func referenceFlag(key string) bool {
	switch key {
	case "httpAuth.username", "httpAuth.password", "metricsAuthKey", "flagsAuthKey", "pprofAuthKey", "mirrorAuthKey",
		"remoteWrite.basicAuth.username", "remoteWrite.basicAuth.password", "remoteWrite.bearerToken", "remoteWrite.oauth2.clientID", "remoteWrite.oauth2.clientSecret":
		return true
	}
	return false
}

func (s *serviceOptions) hidden(name string) bool {
	if slices.Contains(s.secret, name) {
		return true
	}
	lower := strings.ToLower(name)
	for _, part := range []string{"auth", "token", "secret", "password", "oauth", "header", "keyfile", "url", "extrafields", "excludefilter", "pushmetrics.extralabel", "filecollector.glob"} {
		if strings.Contains(lower, part) {
			return true
		}
	}
	return false
}

func (s *serviceOptions) address(name, value string) string {
	if s.hidden(name) {
		return "<redacted>"
	}
	return value
}

var placeholder = regexp.MustCompile(`%\{([a-zA-Z_][a-zA-Z0-9_]*)\}`)

func expand(name, value string) (string, error) {
	if referenceFlag(name) {
		if m := placeholder.FindStringSubmatch(value); m != nil && m[0] == value {
			return "env:" + m[1], nil
		}
	}
	var err error
	out := placeholder.ReplaceAllStringFunc(value, func(v string) string {
		resolved, ok := os.LookupEnv(v[2 : len(v)-1])
		if !ok {
			err = fmt.Errorf("missing environment reference in -%s", name)
		}
		return resolved
	})
	return out, err
}

// Parse into name/value pairs before applying any callbacks. This lets
// command-line settings replace entire environment lists, including repeats.
// Go's flag parser includes the supplied value in some errors. Never echo it.
func (o *options) parse(fs *flag.FlagSet, args []string) error {
	type input struct{ name, value string }
	var items []input
	explicit := map[string]bool{}
	for len(args) > 0 {
		raw := args[0]
		args = args[1:]
		if raw == "--" && len(args) == 0 {
			break
		}
		if !strings.HasPrefix(raw, "-") {
			return errors.New("unexpected positional argument")
		}
		name, v, has := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(raw, "-"), "-"), "=")
		if name == "h" || name == "help" {
			fs.Usage()
			return flag.ErrHelp
		}
		f := fs.Lookup(name)
		if f == nil {
			return errors.New("unknown option, run ovagent -help for the supported flags")
		}
		if !has {
			if b, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && b.IsBoolFlag() {
				v = "true"
			} else if len(args) > 0 {
				v, args = args[0], args[1:]
			} else {
				return fmt.Errorf("missing value for -%s", name)
			}
		}
		if strings.HasPrefix(name, "envflag.") {
			if err := fs.Set(name, v); err != nil {
				return fmt.Errorf("invalid -%s", name)
			}
		}
		items = append(items, input{name, v})
		explicit[name] = true
	}
	s := &o.service
	if s.env {
		fs.VisitAll(func(f *flag.Flag) {
			name := f.Name
			if explicit[name] || strings.HasPrefix(name, "envflag.") {
				return
			}
			key := s.prefix + strings.ReplaceAll(name, ".", "_")
			if v, set := os.LookupEnv(key); set {
				if referenceFlag(name) && !strings.HasPrefix(v, "env:") && !strings.HasPrefix(v, "file://") && !placeholder.MatchString(v) {
					v = "env:" + key
				}
				items = append(items, input{name, v})
			}
		})
	}
	values := make(map[string][]string)
	for _, item := range items {
		name, v := item.name, item.value
		if s.env && placeholder.MatchString(v) {
			var err error
			v, err = expand(name, v)
			if err != nil {
				return err
			}
			s.secret = append(s.secret, name)
		}
		if !strings.HasPrefix(name, "envflag.") {
			if err := fs.Set(name, v); err != nil {
				return fmt.Errorf("invalid -%s option", name)
			}
		}
		values[name] = append(values[name], v)
	}
	s.flags = make(map[string]string, len(values))
	for name, v := range values {
		if s.hidden(name) {
			s.flags[name] = "<redacted>"
		} else {
			s.flags[name] = strings.Join(v, ",")
		}
	}
	return nil
}
