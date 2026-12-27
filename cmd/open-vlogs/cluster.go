package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/credential"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type storageNodes struct {
	config        cluster.Config
	bridge        cluster.BridgeConfig
	tls, insecure proxyList
	values        map[string][]string
}

func (n *storageNodes) flags(fs *flag.FlagSet, c *app.Config) {
	n.values = make(map[string][]string)
	fs.Func("readBridge.victoriaLogs", "standalone VictoriaLogs public HTTP(S) base URL for a read-only frontend, repeatable", func(v string) error {
		n.bridge.VictoriaLogs = append(n.bridge.VictoriaLogs, v)
		return nil
	})
	fs.Func("readBridge.openVLogs", "Open VLogs public HTTP(S) base URL for a read-only frontend, repeatable", func(v string) error {
		n.bridge.OpenVLogs = append(n.bridge.OpenVLogs, v)
		return nil
	})
	fs.Func("insert.victoriaLogs", "VictoriaLogs v1 insert-only HTTP(S) base URL, repeatable, requires -select.disable", func(v string) error {
		n.config.VictoriaLogsInsert = append(n.config.VictoriaLogsInsert, v)
		return nil
	})
	fs.Func("storageNode", "Open VLogs storage endpoint or comma-separated endpoints, repeatable", func(v string) error {
		addresses, err := storageList(v)
		if err != nil {
			return errors.New("invalid storage node list")
		}
		for _, s := range addresses {
			if s == "" {
				return errors.New("empty storageNode")
			}
			n.config.Nodes = append(n.config.Nodes, s)
		}
		return nil
	})
	fs.BoolVar(&c.DisableRPCInsert, "internalinsert.disable", false, "disable internal batch and flush RPC")
	fs.BoolVar(&c.DisableRPCSelect, "internalselect.disable", false, "disable internal search RPC")
	fs.BoolVar(&c.VictoriaRead, "internalselect.victoriaLogs", false, "accept bounded VictoriaLogs v5 reads on authenticated local storage")
	fs.BoolVar(&c.EnableRPCDelete, "internaldelete.enable", false, "permit deletion requests from cluster frontends")
	fs.BoolVar(&c.VictoriaDelete, "internaldelete.victoriaLogs", false, "allow bounded VictoriaLogs v2 tasks on authenticated local storage with -internaldelete.enable")
	fs.IntVar(&c.RPCConcurrency, "internalselect.maxConcurrentRequests", 128, "concurrent internal requests per read or write pool")
	c.RPCMaxInsertBytes = 64 << 20
	fs.Func("internalinsert.maxRequestSize", "maximum wire and decoded size of a storage insert request, default 64MiB", size(&c.RPCMaxInsertBytes))
	fs.IntVar(&n.config.InsertConcurrency, "insert.concurrency", 2, "concurrent writes per storage node before rerouting")
	fs.BoolVar(&n.config.DisableInsertCompression, "insert.disableCompression", false, "send uncompressed storage insert frames")
	fs.BoolVar(&n.config.DisableSelectCompression, "select.disableCompression", false, "request uncompressed storage query and live tail responses")
	fs.IntVar(&n.config.MaxConcurrent, "storageNode.maxConcurrentRequests", 64, "per-node RPC concurrency limit")
	fs.DurationVar(&n.config.Timeout, "storageNode.timeout", 0, "request header and insert timeout, default 30s")
	fs.Var(&n.tls, "storageNode.tls", "require HTTPS on storage connections, optionally per node")
	fs.Var(&n.insecure, "storageNode.tlsInsecureSkipVerify", "disable server certificate verification for testing only, optionally per node")
	for key, help := range map[string]string{
		"tlsCAFile":       "custom trusted roots",
		"tlsServerName":   "storage certificate name if different from hostname",
		"tlsCertFile":     "PEM client certificate chain",
		"tlsKeyFile":      "PEM client private key",
		"username":        "storage administrator username for HTTP Basic authentication",
		"usernameFile":    "read the storage administrator name from this file on each request",
		"password":        "storage password, prefer env:NAME",
		"passwordEnv":     "name of the environment variable holding a storage password",
		"passwordFile":    "read the storage password from this file on every request",
		"bearerToken":     "storage bearer token, prefer env:NAME",
		"bearerTokenEnv":  "name of the environment variable holding the storage token",
		"bearerTokenFile": "read the storage token from this file on every request",
	} {
		// Parse sensitive values after flag.Parse. Returning a syntax error to
		// flag.Func would echo the raw argument, including any credentials.
		fs.Func("storageNode."+key, help+" (one value or one per node)", func(v string) error {
			n.values[key] = append(n.values[key], v)
			return nil
		})
	}
}

func storageList(v string) ([]string, error) {
	items, err := ql.Split(v, ',')
	if err != nil {
		return nil, err
	}
	for i, s := range items {
		items[i], err = ql.Unquote(s)
		if err != nil {
			return nil, err
		}
	}
	return items, nil
}

func (n *storageNodes) open() (*cluster.Client, error) {
	cfg := n.config
	profiles, err := n.profiles(len(cfg.Nodes) + len(cfg.VictoriaLogsInsert))
	if err != nil {
		return nil, err
	}
	cfg.Profiles = profiles
	return cluster.New(cfg)
}

func (n *storageNodes) validateVictoriaInsert(c *app.Config) error {
	if len(n.config.VictoriaLogsInsert) == 0 {
		return nil
	}
	if n.bridging() || len(n.config.Nodes) != 0 {
		return errors.New("-insert.victoriaLogs cannot be combined with storageNode or read bridges")
	}
	return c.ValidateVictoriaInsert()
}

func (n *storageNodes) bridging() bool {
	return len(n.bridge.VictoriaLogs)+len(n.bridge.OpenVLogs) > 0
}

func (n *storageNodes) openBridge(c *app.Config) (*cluster.ReadBridge, error) {
	if len(n.config.Nodes) != 0 || c.EnableDelete || c.EnableRPCDelete || c.DisableSelect || c.Demo {
		return nil, errors.New("read bridge cannot use storageNode, deletion, disabled public selection or demo mode")
	}
	cfg := n.bridge
	cfg.Timeout = n.config.Timeout
	profiles, err := n.profiles(len(cfg.VictoriaLogs) + len(cfg.OpenVLogs))
	if err != nil {
		return nil, err
	}
	cfg.Profiles = profiles
	b, err := cluster.NewReadBridge(cfg)
	if err != nil {
		return nil, err
	}
	// Supply only a search source. An app without DB or Cluster mounts
	// neither administrative storage routes nor any private storage RPCs.
	c.DisableInsert, c.DisableRPCInsert, c.DisableRPCSelect, c.DisableSamples = true, true, true, true
	c.Search.Source = b
	return b, nil
}

func (n *storageNodes) profiles(count int) ([]cluster.Profile, error) {
	values := map[string][]string{}
	for name, args := range n.values {
		var items []string
		for _, arg := range args {
			list, err := storageList(arg)
			if err != nil {
				return nil, fmt.Errorf("invalid storageNode.%s list", name)
			}
			items = append(items, list...)
		}
		if len(items) != 1 && len(items) != count {
			return nil, fmt.Errorf("storageNode.%s requires one value or one per node", name)
		}
		values[name] = items
	}
	for _, bs := range []proxyList{n.tls, n.insecure} {
		if len(bs) > 1 && len(bs) != count {
			return nil, errors.New("storage TLS options require one value or one per node")
		}
	}
	profiles := make([]cluster.Profile, count)
	for i := range count {
		get := func(name string) string {
			items := values[name]
			switch len(items) {
			case 0:
				return ""
			case 1:
				return items[0]
			default:
				return items[i]
			}
		}
		enabled := func(bs proxyList) bool { return len(bs) == 1 && bs[0] || len(bs) > 1 && bs[i] }
		profile, err := storageProfile(get, enabled(n.tls), enabled(n.insecure))
		if err != nil {
			return nil, fmt.Errorf("storage node %d: %w", i+1, err)
		}
		profiles[i] = profile
	}
	return profiles, nil
}

func storageProfile(get func(string) string, secure, insecure bool) (cluster.Profile, error) {
	var p cluster.Profile
	resolve := func(key string) (credential.Source, error) {
		raw, env, path := get(key), get(key+"Env"), get(key+"File")
		if raw != "" && (env != "" || path != "") || env != "" && path != "" {
			return credential.Source{}, fmt.Errorf("choose one source for storageNode.%s", key)
		}
		if raw != "" {
			return credential.Value(raw)
		}
		return credential.Source{Env: env, File: path}, nil
	}
	user, err := resolve("username")
	if err != nil {
		return p, err
	}
	password, err := resolve("password")
	if err != nil {
		return p, err
	}
	token, err := resolve("bearerToken")
	if err != nil {
		return p, err
	}
	if user.Configured() != password.Configured() || user.Configured() && token.Configured() {
		return p, errors.New("choose a bearer token or paired Basic credentials")
	}
	if token.Configured() {
		p.Authorization = func() (string, error) {
			s, err := token.Read()
			if err != nil || strings.ContainsAny(s, " \t") {
				return "", errors.New("invalid storage bearer credential")
			}
			return "Bearer " + s, nil
		}
	} else if user.Configured() {
		p.Authorization = func() (string, error) {
			name, err := user.Read()
			if err != nil || strings.Contains(name, ":") {
				return "", errors.New("missing or invalid storage username")
			}
			pw, err := password.Read()
			if err != nil {
				return "", errors.New("missing or invalid storage password")
			}
			return "Basic " + base64.StdEncoding.EncodeToString([]byte(name+":"+pw)), nil
		}
	}
	if p.Authorization != nil {
		if _, err := p.Authorization(); err != nil {
			return p, err
		}
	}
	ca, cert, key, name := get("tlsCAFile"), get("tlsCertFile"), get("tlsKeyFile"), get("tlsServerName")
	if secure || insecure || ca != "" || name != "" || cert != "" || key != "" {
		if insecure && (ca != "" || cert != "" || key != "" || p.Authorization != nil) {
			return p, errors.New("cannot send credentials or configure a trust root when storage TLS verification is disabled")
		}
		t := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: name, InsecureSkipVerify: insecure}
		if ca != "" {
			data, err := os.ReadFile(ca)
			if err != nil {
				return p, errors.New("cannot read storage CA file")
			}
			t.RootCAs = x509.NewCertPool()
			if !t.RootCAs.AppendCertsFromPEM(data) {
				return p, errors.New("invalid storage CA file")
			}
		}
		if cert != "" || key != "" {
			t.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				pair, err := tls.LoadX509KeyPair(cert, key)
				if err != nil {
					return nil, errors.New("cannot load storage client certificate and key")
				}
				return &pair, nil
			}
			if _, err := t.GetClientCertificate(nil); err != nil {
				return p, err
			}
		}
		p.TLS = t
	}
	return p, nil
}
