package migrate

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Cluster discovery uses the reader identity and no tenant headers.
func (e *endpoint) metadata(ctx context.Context, route string, form url.Values, dst any) error {
	resp, err := e.do(ctx, route, "application/x-www-form-urlencoded", e.auth, strings.NewReader(form.Encode()), adminRequest)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || resp.StatusCode != http.StatusOK {
		return errors.New("expected cluster metadata as HTTP 200 JSON")
	}
	const limit = 8 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(raw) > limit || !queryFinished(resp) {
		return errors.New("incomplete or oversized cluster metadata")
	}
	if json.Unmarshal(raw, dst) != nil {
		return errors.New("malformed cluster metadata")
	}
	return nil
}

// The returned addresses are identities only. Never dial an address reported
// by a server or expose it in an error, checkpoint or report.
func peerName(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || len(raw) > 4096 {
		return "", errors.New("invalid cluster peer identity")
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip := net.ParseIP(host); ip != nil {
		host = ip.String()
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 || host == "" {
		return "", errors.New("invalid cluster peer address")
	}
	return u.Scheme + "://" + net.JoinHostPort(host, strconv.FormatUint(n, 10)) + path.Clean("/"+u.Path), nil
}

func (e *endpoint) peers(ctx context.Context) ([]string, error) {
	var result struct {
		OK    bool                              `json:"ok"`
		Nodes []struct{ Address, State string } `json:"nodes"`
	}
	if err := e.metadata(ctx, "/api/cluster/probe", nil, &result); err != nil {
		return nil, err
	}
	if !result.OK || len(result.Nodes) == 0 || len(result.Nodes) > 4096 {
		return nil, errors.New("cluster probe failed or no complete peer set")
	}
	names := make([]string, len(result.Nodes))
	for i, node := range result.Nodes {
		if node.State != "reachable" {
			return nil, errors.New("cluster peer is unavailable")
		}
		name, err := peerName(node.Address)
		if err != nil {
			return nil, err
		}
		names[i] = name
	}
	slices.Sort(names)
	if len(slices.Compact(names)) != len(names) {
		return nil, errors.New("duplicate cluster peer")
	}
	return names, nil
}

func compareTenants(a, b logdata.Tenant) int {
	if v := cmp.Compare(a.Account, b.Account); v != 0 {
		return v
	}
	return cmp.Compare(a.Project, b.Project)
}

func (e *endpoint) tenants(ctx context.Context, w interval) ([]logdata.Tenant, error) {
	var ids []struct {
		Account *uint32 `json:"account_id"`
		Project *uint32 `json:"project_id"`
	}
	form := url.Values{"start": {logdata.FormatTime(w.start)}, "end": {logdata.FormatTime(w.end)}, "allow_partial_response": {"0"}, "timeout": {e.timeout.String()}}
	if err := e.metadata(ctx, "/select/tenant_ids", form, &ids); err != nil {
		return nil, err
	}
	if ids == nil || len(ids) > 65536 {
		return nil, errors.New("missing or excessive tenant list")
	}
	list := make([]logdata.Tenant, len(ids))
	for i, id := range ids {
		if id.Account == nil || id.Project == nil {
			return nil, errors.New("incomplete tenant identity")
		}
		list[i] = logdata.Tenant{Account: *id.Account, Project: *id.Project}
	}
	slices.SortFunc(list, compareTenants)
	if len(slices.Compact(list)) != len(list) {
		return nil, errors.New("duplicate tenant identity")
	}
	return list, nil
}

type topology struct {
	Source, Destination []string
}

func (j *job) inspectPools(ctx context.Context) (topology, error) {
	var p topology
	var err error
	if p.Source, err = j.source.peers(ctx); err != nil {
		return p, fmt.Errorf("source cluster: %w", err)
	}
	if p.Destination, err = j.target.peers(ctx); err != nil {
		return p, fmt.Errorf("destination cluster: %w", err)
	}
	// Also reject the same host, port and prefix across HTTP and HTTPS.
	set := make(map[string]bool)
	for _, peer := range p.Source {
		_, address, _ := strings.Cut(peer, "://")
		set[address] = true
	}
	for _, peer := range p.Destination {
		_, address, _ := strings.Cut(peer, "://")
		if set[address] {
			return p, errors.New("source and destination have overlapping peers")
		}
	}
	return p, nil
}

func (p topology) check(ctx context.Context, j *job) error {
	current, err := j.inspectPools(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(p.Source, current.Source) || !slices.Equal(p.Destination, current.Destination) {
		return errors.New("cluster peer membership changed")
	}
	return nil
}
