package collector

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// An explicit origin never inherits a projected token or trust bundle. An
// incomplete in-cluster configuration must not downgrade to path-only reads.
func (p *podCatalog) configureAPI() error {
	cfg := &p.cfg
	if cfg.Offline {
		if cfg.APIServer != "" || cfg.Watch || cfg.Bearer.configured() || cfg.CAFile != "" || cfg.ServiceAccountDir != "" {
			return errors.New("offline pod collection conflicts with Kubernetes API options")
		}
		return nil
	}
	if cfg.APIServer != "" {
		if cfg.ServiceAccountDir != "" || !cfg.Bearer.configured() || !validResourceName(cfg.NodeName) {
			return errors.New("explicit pod API discovery requires nodeName and a token source without serviceAccountDir")
		}
		return nil
	}
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT_HTTPS")
	if port == "" {
		port = os.Getenv("KUBERNETES_SERVICE_PORT")
	}
	if host == "" && port == "" {
		if cfg.Watch || cfg.Bearer.configured() || cfg.CAFile != "" || cfg.ServiceAccountDir != "" {
			return errors.New("pod discovery options require a Kubernetes API server")
		}
		return nil
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || net.ParseIP(host) == nil && !validResourceName(host) {
		return errors.New("invalid Kubernetes service host or port")
	}
	cfg.APIServer = "https://" + net.JoinHostPort(host, port)
	if !cfg.WatchSet {
		cfg.Watch = true
	}
	dir := cfg.ServiceAccountDir
	if dir == "" {
		dir = "/var/run/secrets/kubernetes.io/serviceaccount"
	}
	if !cfg.Bearer.configured() {
		cfg.Bearer.File = filepath.Join(dir, "token")
	}
	if cfg.CAFile == "" {
		cfg.CAFile = filepath.Join(dir, "ca.crt")
	}
	if cfg.NodeName == "" {
		cfg.NodeName = os.Getenv("NODE_NAME")
	}
	if cfg.NodeName != "" {
		if !validResourceName(cfg.NodeName) {
			return errors.New("invalid Kubernetes node name")
		}
		return nil
	}
	// A minimal DaemonSet need not inject spec.nodeName. Resolve the
	// collector's own Pod using only the same list permission as discovery.
	p.selfName = os.Getenv("HOSTNAME")
	if p.selfName == "" {
		p.selfName, _ = os.Hostname()
	}
	ns, err := (Secret{File: filepath.Join(dir, "namespace")}).read()
	if err != nil || !validResourceName(ns) || !validResourceName(p.selfName) {
		return errors.New("cannot identify collector Pod, set kubernetesCollector.nodeName")
	}
	p.selfNamespace = ns
	return nil
}

func validResourceName(s string) bool {
	return validDNSName(s) && !strings.Contains(s, "_") && !strings.HasSuffix(s, ".")
}

func (p *podCatalog) resolveNode(ctx context.Context, budget *int64) error {
	var self struct {
		Items    []podMetadata
		Metadata struct{ Continue string }
	}
	q := url.Values{"fieldSelector": {"metadata.name=" + p.selfName}, "limit": {"2"}}
	if err := p.get(ctx, "namespaces/"+p.selfNamespace+"/pods?"+q.Encode(), &self, budget); err != nil {
		return err
	}
	if len(self.Items) != 1 || self.Metadata.Continue != "" {
		return errors.New("expected one collector Pod")
	}
	pod := self.Items[0]
	if pod.Metadata.Name != p.selfName || pod.Metadata.Namespace != p.selfNamespace || !validResourceName(pod.Spec.NodeName) {
		return errors.New("cannot determine collector Pod node")
	}
	p.cfg.NodeName = pod.Spec.NodeName
	return nil
}

// Keep both lists bounded and publish neither until the last page validates.
func listResources[T any](ctx context.Context, p *podCatalog, resource, selector string, budget *int64, visit func(T) error) (string, error) {
	q := url.Values{"limit": {"250"}}
	if selector != "" {
		q.Set("fieldSelector", selector)
	}
	var version string
	for pages := 0; pages < 128; pages++ {
		var response struct {
			Metadata struct{ Continue, ResourceVersion string }
			Items    []T
		}
		if err := p.get(ctx, resource+"?"+q.Encode(), &response, budget); err != nil {
			return "", err
		}
		v := response.Metadata.ResourceVersion
		if response.Items == nil || len(v) > 1024 || pages > 0 && v != version || resource == "pods" && p.cfg.Watch && v == "" {
			return "", errors.New("missing Kubernetes list or inconsistent resource version")
		}
		version = v
		for _, item := range response.Items {
			if err := visit(item); err != nil {
				return "", err
			}
		}
		if response.Metadata.Continue == "" {
			return version, nil
		}
		q.Set("continue", response.Metadata.Continue)
	}
	return "", errors.New("too many Kubernetes API pages")
}

type metadataObject struct{ Metadata objectMeta }

func (p *podCatalog) loadNamespaces(ctx context.Context, pods map[string]podMetadata, budget *int64) error {
	required := make(map[string]objectMeta)
	for _, pod := range pods {
		required[pod.Metadata.Namespace] = objectMeta{}
	}
	if len(required) == 0 {
		return nil
	}
	if len(required) > 512 {
		return errors.New("too many namespaces in pod discovery")
	}
	_, err := listResources(ctx, p, "namespaces", "", budget, func(ns metadataObject) error {
		name := ns.Metadata.Name
		if name == "" {
			return errors.New("missing namespace identity in Kubernetes list")
		}
		if prev, ok := required[name]; ok {
			if prev.Name != "" {
				return errors.New("duplicate namespace in Kubernetes list")
			}
			required[name] = ns.Metadata
		}
		return nil
	})
	if err != nil {
		return err
	}
	for uid, pod := range pods {
		pod.namespace = required[pod.Metadata.Namespace]
		if pod.namespace.Name == "" {
			return errors.New("missing namespace for discovered pod")
		}
		pods[uid] = pod
	}
	return nil
}
