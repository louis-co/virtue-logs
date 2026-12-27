package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/credential"
	"github.com/louis-co/open-vlogs/internal/search"
)

// A grant is shared only across equivalent versions of one identity. An
// authenticated request must join before dispatch. A reload may retire the
// grant between authentication and dispatch, in which case bind fails closed.
type grant struct {
	mu      sync.Mutex
	retired bool
	active  map[*session]struct{}
}

type session struct{ cancel context.CancelFunc }

func (g *grant) bind(parent context.Context) (context.Context, func()) {
	if g == nil {
		return parent, func() {}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.retired {
		return nil, nil
	}
	if g.active == nil {
		g.active = make(map[*session]struct{})
	}
	ctx, cancel := context.WithCancel(parent)
	s := &session{cancel}
	g.active[s] = struct{}{}
	return ctx, func() {
		g.mu.Lock()
		delete(g.active, s)
		g.mu.Unlock()
		cancel()
	}
}

func (g *grant) retire() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.retired = true
	pending := g.active
	g.active = nil
	g.mu.Unlock()
	for s := range pending {
		s.cancel()
	}
}

// Only aggregate state is safe to expose, even to an administrator.
type policyState struct {
	Generation  uint64    `json:"generation"`
	Identities  int       `json:"identities"`
	LoadedAt    time.Time `json:"loaded_at"`
	Reloads     uint64    `json:"reloads"`
	Failures    uint64    `json:"failures"`
	LastSuccess bool      `json:"last_success"`
}

func (a *Access) status() policyState {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.state
}

// Load compiles every policy and resolves every credential before publishing
// the new, immutable identities. Failed attempts leave all grants intact.
func (a *Access) Load(name string) error {
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	return a.load(name)
}

func (a *Access) Reload() error {
	a.reloadMu.Lock()
	defer a.reloadMu.Unlock()
	if a.file == "" {
		return errors.New("no access policy configured")
	}
	return a.load(a.file)
}

func (a *Access) load(name string) error {
	ids, err := readPolicy(name)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.file != "" {
		a.state.Reloads++
	}
	a.state.LastSuccess = err == nil
	if err != nil {
		a.state.Failures++
		return err
	}
	a.file = name
	existing := make(map[string]*Identity, len(a.users))
	for i := range a.users {
		id := &a.users[i]
		existing[id.token] = id
	}
	changed := len(a.users) != len(ids)
	for i := range ids {
		id := &ids[i]
		old := existing[id.token]
		if old != nil && id.equivalent(old) {
			id.grant = old.grant
			delete(existing, id.token)
		} else {
			id.grant = &grant{}
			changed = true
		}
	}
	for _, old := range existing {
		old.grant.retire()
	}
	if changed {
		a.state.Generation++
		a.state.LoadedAt = time.Now().UTC()
		a.state.Identities = len(ids)
	}
	a.users = ids
	return nil
}

func (id *Identity) equivalent(other *Identity) bool {
	return id.Admin == other.Admin && id.Read == other.Read && id.Write == other.Write && id.Tenant == other.Tenant &&
		slices.Equal(id.Hidden, other.Hidden) && slices.Equal(id.Filters, other.Filters) && maps.Equal(id.ExtraFields, other.ExtraFields)
}

// Projected Secret volumes can swap every file via one symlink during a
// reload. Pin the observed file identities until the whole read succeeds.
type policyInputs map[string]os.FileInfo

func (files policyInputs) track(name string) error {
	if _, seen := files[name]; seen {
		return errors.New("repeated policy input file")
	}
	info, err := os.Stat(name)
	if err != nil || !info.Mode().IsRegular() {
		return errors.New("policy input must be a readable regular file")
	}
	files[name] = info
	return nil
}

func (files policyInputs) unchanged() bool {
	for path, before := range files {
		after, err := os.Stat(path)
		if err != nil || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
			return false
		}
	}
	return true
}

func readPolicy(name string) ([]Identity, error) {
	files := policyInputs{}
	if err := files.track(name); err != nil {
		return nil, err
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, errors.New("cannot open access policy")
	}
	defer f.Close()
	const maxPolicyBytes = 8 << 20
	data, err := io.ReadAll(io.LimitReader(f, maxPolicyBytes+1))
	if err != nil || len(data) > maxPolicyBytes {
		return nil, errors.New("cannot read access policy or policy exceeds 8 MiB")
	}
	if !utf8.Valid(data) || !json.Valid(data) || !validPolicyValue(json.NewDecoder(bytes.NewReader(data)), 0) {
		return nil, errors.New("invalid access policy JSON, duplicate field or null value")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var ids []Identity
	if err = dec.Decode(&ids); err != nil || len(ids) == 0 {
		return nil, errors.New("expected a nonempty array of access identities with known fields")
	}
	seen := make(map[string]bool, len(ids))
	for i := range ids {
		id := &ids[i]
		if err := id.resolve(filepath.Dir(name), files); err != nil {
			return nil, fmt.Errorf("access policy entry %d: %w", i, err)
		}
		if seen[id.token] {
			return nil, errors.New("duplicate access credential")
		}
		seen[id.token] = true
	}
	if !files.unchanged() {
		return nil, errors.New("policy inputs changed during reload, retry after rotation")
	}
	return ids, nil
}

// encoding/json otherwise merges repeated object keys, matches struct names
// case-insensitively and silently maps null to zero values (including tenant).
func validPolicyValue(dec *json.Decoder, depth int) bool {
	token, err := dec.Token()
	if err != nil || token == nil || depth > 8 {
		return false
	}
	delim, container := token.(json.Delim)
	if !container {
		return true
	}
	seen := map[string]bool{}
	for dec.More() {
		if delim == '{' {
			key, err := dec.Token()
			k, ok := key.(string)
			if err != nil || !ok || k == "" {
				return false
			}
			k = strings.ToLower(k)
			if seen[k] {
				return false
			}
			seen[k] = true
		}
		if !validPolicyValue(dec, depth+1) {
			return false
		}
	}
	_, err = dec.Token()
	return err == nil
}

func (id *Identity) resolve(dir string, files policyInputs) error {
	if (id.TokenEnv == "") == (id.TokenFile == "") {
		return errors.New("set exactly one of token_env and token_file")
	}
	src := credential.Source{Env: id.TokenEnv, File: id.TokenFile}
	if src.File != "" && !filepath.IsAbs(src.File) {
		src.File = filepath.Join(dir, src.File)
	}
	if src.File != "" {
		if err := files.track(src.File); err != nil {
			return err
		}
	}
	token, err := src.Read()
	if err != nil || strings.IndexFunc(token, func(r rune) bool { return r <= 32 || r == 127 || r == ',' }) >= 0 {
		return errors.New("credential is missing or invalid")
	}
	id.token = token
	if !id.Admin && !id.Read && !id.Write {
		return errors.New("identity has no permissions")
	}
	if id.Admin && (len(id.Filters) > 0 || len(id.Hidden) > 0 || len(id.ExtraFields) > 0 || id.Tenant.Account != 0 || id.Tenant.Project != 0) {
		return errors.New("administrator cannot have tenant restrictions")
	}
	for k, v := range id.ExtraFields {
		if k == "" || v == "" || strings.TrimSpace(k) != k || len(k) > 128 || k == "_time" || k == "_stream" || k == "_stream_id" || k == "_msg" || strings.ContainsAny(k, ",=") {
			return errors.New("invalid forced extra field")
		}
	}
	for _, key := range id.Hidden {
		if strings.TrimSpace(key) == "" {
			return errors.New("invalid hidden field")
		}
	}
	if len(id.Filters) > 0 {
		_, err := search.Compile(context.Background(), nil, search.Request{Query: "*", Policy: id.Filters, Hidden: id.Hidden, Tenant: id.Tenant})
		if err != nil {
			return errors.New("invalid access filter")
		}
	}
	return nil
}

func (a *App) accessRoutes() {
	ac := a.cfg.Access
	if ac == nil || ac.status().Generation == 0 {
		return
	}
	a.mux.HandleFunc("GET /api/access", func(w http.ResponseWriter, r *http.Request) { sendJSON(w, ac.status()) })
	a.mux.HandleFunc("POST /api/access/reload", func(w http.ResponseWriter, r *http.Request) {
		if err := ac.Reload(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sendJSON(w, ac.status())
	})
}
