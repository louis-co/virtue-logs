package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// PodConfig defaults to in-cluster discovery when Kubernetes service
// variables are present. Offline explicitly selects path-only collection.
type PodConfig struct {
	Root, DockerRoot, APIServer, NodeName, CAFile, ExcludeFilter string
	Bearer                                                       Secret
	ServiceAccountDir                                            string
	Offline, Watch, WatchSet                                     bool
	IncludePodLabels, IncludePodAnnotations                      bool
	IncludeNodeLabels, IncludeNodeAnnotations                    bool
	IncludeNamespaceLabels, IncludeNamespaceAnnotations          bool
}

var podStreamFields = []string{"kubernetes.container_name", "kubernetes.pod_name", "kubernetes.pod_namespace"}

type podCatalog struct {
	cfg                                                 PodConfig
	client                                              *http.Client
	exclude                                             func(ql.Row) bool
	index                                               map[string]podMetadata
	version                                             string
	selfName, selfNamespace                             string
	needNode, needNamespace, needPodIP, needContainerID bool
}

type objectMeta struct {
	Name, Namespace, UID string
	Labels, Annotations  map[string]string
}
type containerStatus struct {
	Name, ContainerID string
	RestartCount      uint32
}
type podMetadata struct {
	Metadata objectMeta
	Spec     struct{ NodeName string }
	Status   struct {
		PodIP                                                                string
		ContainerStatuses, InitContainerStatuses, EphemeralContainerStatuses []containerStatus
	}
	node, namespace objectMeta
}

func newPodCatalog(cfg PodConfig) (*podCatalog, error) {
	if cfg.Root == "" {
		cfg.Root = "/var/log/pods"
	}
	abs, err := filepath.Abs(cfg.Root)
	if err != nil {
		return nil, err
	}
	if strings.ContainsAny(abs, "\\*?[{") {
		return nil, errors.New("pod log root must be a literal path")
	}
	cfg.Root = abs
	p := &podCatalog{cfg: cfg, needNode: cfg.IncludeNodeLabels || cfg.IncludeNodeAnnotations,
		needNamespace: cfg.IncludeNamespaceLabels || cfg.IncludeNamespaceAnnotations}
	if err := validateDockerRoot(cfg.DockerRoot); err != nil {
		return nil, err
	}
	if err := p.configureAPI(); err != nil {
		return nil, err
	}
	cfg = p.cfg
	if cfg.ExcludeFilter != "" {
		parts, err := ql.Split(cfg.ExcludeFilter, '|')
		if err != nil || len(parts) != 1 {
			return nil, errors.New("pod exclusion accepts a single filter")
		}
		filter, err := predicate.Compile(cfg.ExcludeFilter, ql.Env{})
		if err != nil {
			return nil, fmt.Errorf("pod exclusion: %w", err)
		}
		if err := p.checkFilter(filter.Fields); err != nil {
			return nil, err
		}
		p.exclude = filter.Match
	}
	if cfg.APIServer == "" {
		if p.needNode || p.needNamespace || cfg.IncludePodAnnotations {
			return nil, errors.New("requested metadata requires Kubernetes API discovery")
		}
		return p, nil
	}
	if _, err := cfg.Bearer.read(); err != nil {
		return nil, err
	}
	u, err := endpoint(cfg.APIServer, true)
	if err != nil || u.RawQuery != "" || u.ForceQuery {
		return nil, errors.New("invalid Kubernetes API server")
	}
	p.cfg.APIServer = strings.TrimSuffix(u.String(), "/")
	p.client, err = httpClient(cfg.CAFile, "", "", "", 10*time.Second)
	if err != nil {
		return nil, err
	}
	return p, nil
}

// Use the compiler's dependencies, including quoted fields, negation and
// both sides of field comparisons. A nil set cannot be resolved statically.
func (p *podCatalog) checkFilter(fields []string) error {
	if fields == nil {
		return errors.New("pod exclusion requires explicit metadata field names")
	}
	for _, field := range fields {
		switch field {
		case "kubernetes.pod_namespace", "kubernetes.pod_name", "kubernetes.pod_uid",
			"kubernetes.container_name", "kubernetes.container_restart_count":
			continue
		case "kubernetes.pod_node_name":
			if p.cfg.NodeName != "" || p.cfg.APIServer != "" {
				continue
			}
			return errors.New("pod node exclusion requires nodeName or Kubernetes discovery")
		case "kubernetes.pod_ip":
			p.needPodIP = true
		case "kubernetes.container_id":
			p.needContainerID = true
		default:
			group, key, _ := strings.Cut(strings.TrimPrefix(field, "kubernetes."), ".")
			if !strings.HasPrefix(field, "kubernetes.") || key == "" {
				return errors.New("unsupported pod exclusion field")
			}
			switch group {
			case "pod_labels", "pod_annotations":
			case "node_labels", "node_annotations":
				p.needNode = true
			case "namespace_labels", "namespace_annotations":
				p.needNamespace = true
			default:
				return errors.New("unsupported pod exclusion field")
			}
		}
		if p.cfg.APIServer == "" {
			return errors.New("pod exclusion requires Kubernetes API metadata")
		}
	}
	return nil
}

func (p *podCatalog) get(ctx context.Context, path string, result any, budget *int64) error {
	token, err := p.cfg.Bearer.read()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", p.cfg.APIServer+"/api/v1/"+path, nil)
	if err != nil {
		return errors.New("invalid Kubernetes API path")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := p.client.Do(req)
	if err != nil {
		return errors.New("Kubernetes API request failed")
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("Kubernetes API returned HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, min(*budget, 16<<20)+1))
	if err != nil || int64(len(data)) > min(*budget, 16<<20) {
		return errors.New("Kubernetes response exceeds discovery budget")
	}
	*budget -= int64(len(data))
	if err := json.Unmarshal(data, result); err != nil {
		return errors.New("malformed Kubernetes API response")
	}
	return nil
}

// Refresh publishes one complete snapshot. The caller pauses reads when an
// API-backed filter cannot be evaluated using current authorized metadata.
func (p *podCatalog) refresh(ctx context.Context) error {
	if p.client == nil {
		return nil
	}
	// Do not retain an older authorization snapshot across a failed refresh.
	p.index, p.version = nil, ""
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	budget := int64(64 << 20)
	if p.cfg.NodeName == "" {
		if err := p.resolveNode(ctx, &budget); err != nil {
			return err
		}
	}
	var node metadataObject
	if p.needNode {
		if err := p.get(ctx, "nodes/"+url.PathEscape(p.cfg.NodeName), &node, &budget); err != nil {
			return err
		}
		if node.Metadata.Name != p.cfg.NodeName {
			return errors.New("missing or mismatched Kubernetes node")
		}
	}
	found := map[string]podMetadata{}
	version, err := listResources(ctx, p, "pods", "spec.nodeName="+p.cfg.NodeName, &budget, func(pod podMetadata) error {
		meta := pod.Metadata
		if meta.UID == "" || meta.Namespace == "" || meta.Name == "" || pod.Spec.NodeName != p.cfg.NodeName {
			return errors.New("incomplete or mismatched Kubernetes pod")
		}
		if _, exists := found[meta.UID]; exists {
			return errors.New("duplicate pod UID in Kubernetes list")
		}
		pod.node = node.Metadata
		found[meta.UID] = pod
		return nil
	})
	if err != nil {
		return err
	}
	if p.needNamespace {
		if err := p.loadNamespaces(ctx, found, &budget); err != nil {
			return err
		}
	}
	p.index, p.version = found, version
	return nil
}

func (p *podCatalog) fields(path string) (map[string]string, bool) {
	rel, err := filepath.Rel(p.cfg.Root, path)
	if err != nil {
		return nil, false
	}
	parts := strings.Split(rel, "/")
	if len(parts) != 3 || !strings.HasSuffix(parts[2], ".log") {
		return nil, false
	}
	meta := strings.Split(parts[0], "_")
	if len(meta) != 3 || meta[0] == "" || meta[1] == "" || meta[2] == "" {
		return nil, false
	}
	restart := strings.TrimSuffix(parts[2], ".log")
	count, err := strconv.ParseUint(restart, 10, 32)
	if err != nil {
		return nil, false
	}
	cfg := p.cfg
	pod, ok := p.index[meta[2]]
	if p.client != nil && (!ok || pod.Metadata.Namespace != meta[0] || pod.Metadata.Name != meta[1]) {
		return nil, false
	}
	fields := map[string]string{
		"kubernetes.pod_namespace": meta[0], "kubernetes.pod_name": meta[1], "kubernetes.pod_uid": meta[2],
		"kubernetes.container_name": parts[1], "kubernetes.container_restart_count": restart,
		"kubernetes.pod_node_name": cfg.NodeName, "kubernetes.pod_ip": pod.Status.PodIP,
	}
	for _, statuses := range [][]containerStatus{pod.Status.ContainerStatuses, pod.Status.InitContainerStatuses, pod.Status.EphemeralContainerStatuses} {
		for _, c := range statuses {
			// A previous restart's log cannot be filtered using the current ID.
			if c.Name == parts[1] && uint64(c.RestartCount) == count {
				id := c.ContainerID
				if _, v, ok := strings.Cut(id, "://"); ok {
					id = v
				}
				fields["kubernetes.container_id"] = id
			}
		}
	}
	if p.needPodIP && pod.Status.PodIP == "" || p.needContainerID && fields["kubernetes.container_id"] == "" {
		return nil, false
	}
	// Evaluate the exclusion against all available metadata before deciding
	// which optional fields may be sent to the remote.
	var omit []string
	add := func(prefix string, src map[string]string, include bool) {
		for k, v := range src {
			name := "kubernetes." + prefix + "." + k
			fields[name] = v
			if !include || len(name) > 128 {
				omit = append(omit, name)
			}
		}
	}
	add("pod_labels", pod.Metadata.Labels, cfg.IncludePodLabels)
	add("pod_annotations", pod.Metadata.Annotations, cfg.IncludePodAnnotations)
	add("node_labels", pod.node.Labels, cfg.IncludeNodeLabels)
	add("node_annotations", pod.node.Annotations, cfg.IncludeNodeAnnotations)
	add("namespace_labels", pod.namespace.Labels, cfg.IncludeNamespaceLabels)
	add("namespace_annotations", pod.namespace.Annotations, cfg.IncludeNamespaceAnnotations)
	if p.exclude != nil && p.exclude(ql.Row{Fields: fields}) {
		return nil, false
	}
	for _, k := range omit {
		delete(fields, k)
	}
	return fields, true
}
