package collector

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/net/http/httpguts"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// OAuth2Config contains references to client credentials. The token endpoint
// has its own trust settings and never receives receiver or proxy credentials.
type OAuth2Config struct {
	ClientID, ClientSecret, EndpointParams Secret
	TokenURL, Scopes, PublicParams         string
	CAFile, ServerName, AuthStyle          string
}

func (c OAuth2Config) configured() bool { return c != (OAuth2Config{}) }

type oauthClient struct {
	cfg    OAuth2Config
	client *http.Client
	scopes []string
	style  oauth2.AuthStyle
	gate   chan struct{}
	// The gate protects the current token and its originating credentials.
	// Never bind a reusable token source to a completed send's context.
	token              *oauth2.Token
	fingerprint        [32]byte
	requests, failures atomic.Uint64
}

func newOAuth(c OAuth2Config, timeout, handshake time.Duration) (*oauthClient, error) {
	if !c.ClientID.configured() || !c.ClientSecret.configured() || c.TokenURL == "" {
		return nil, errors.New("OAuth2 requires a token URL, client ID and client secret")
	}
	u, err := endpoint(c.TokenURL, true)
	if err != nil || u.RawQuery != "" || u.ForceQuery || strings.HasPrefix(u.Hostname(), "srv+") {
		return nil, errors.New("invalid OAuth2 token URL, use HTTPS outside loopback without embedded credentials or query parameters")
	}
	if u.Scheme != "https" && (c.CAFile != "" || c.ServerName != "") {
		return nil, errors.New("OAuth2 TLS options require an HTTPS token endpoint")
	}
	if c.EndpointParams.configured() && c.PublicParams != "" {
		return nil, errors.New("choose one OAuth2 endpoint parameter source")
	}
	auth := &oauthClient{cfg: c, gate: make(chan struct{}, 1)}
	switch c.AuthStyle {
	case "", "header":
		auth.style = oauth2.AuthStyleInHeader
	case "params":
		auth.style = oauth2.AuthStyleInParams
	default:
		return nil, errors.New("expected OAuth2 authStyle header or params")
	}
	if c.Scopes != "" {
		for raw := range strings.SplitSeq(c.Scopes, ";") {
			s := strings.TrimSpace(raw)
			if s == "" || len(s) > 1024 || len(auth.scopes) >= 64 || strings.IndexFunc(s, func(r rune) bool { return r < 0x21 || r > 0x7e || r == '"' || r == '\\' }) >= 0 {
				return nil, errors.New("invalid OAuth2 scopes, separate scope names with semicolons")
			}
			auth.scopes = append(auth.scopes, s)
		}
	}
	if _, _, err := auth.credentials(); err != nil {
		return nil, err
	}
	client, err := httpClient(c.CAFile, "", "", c.ServerName, timeout)
	if err != nil {
		return nil, errors.New("cannot configure OAuth2 token client TLS")
	}
	client.Transport.(*http.Transport).TLSHandshakeTimeout = handshake
	auth.client = client
	return auth, nil
}

func endpointParams(raw string, public bool) (url.Values, error) {
	if raw == "" {
		return nil, nil
	}
	bad := errors.New("invalid OAuth2 endpoint parameters, expected a flat JSON object of non-reserved string fields")
	if len(raw) > 64<<10 {
		return nil, bad
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, bad
	}
	params := url.Values{}
	for dec.More() {
		tok, err := dec.Token()
		name, ok := tok.(string)
		if err != nil || !ok || !httpguts.ValidHeaderFieldName(name) || len(name) > 128 || params.Has(name) || len(params) >= 64 {
			return nil, bad
		}
		switch strings.ToLower(name) {
		case "client_id", "client_secret", "grant_type", "scope", "access_token", "refresh_token", "client_assertion", "client_assertion_type":
			return nil, bad
		}
		if public && name != "audience" && name != "resource" {
			return nil, errors.New("only public audience and resource may be set directly, use OAuth2 endpointParamsEnv or endpointParamsFile")
		}
		tok, err = dec.Token()
		value, ok := tok.(string)
		if err != nil || !ok || strings.ContainsAny(value, "\r\n\x00") {
			return nil, bad
		}
		params.Set(name, value)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return nil, bad
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, bad
	}
	return params, nil
}

func (a *oauthClient) credentials() (*clientcredentials.Config, [32]byte, error) {
	var key [32]byte
	id, err := a.cfg.ClientID.read()
	if err != nil {
		return nil, key, err
	}
	secret, err := a.cfg.ClientSecret.read()
	if err != nil {
		return nil, key, err
	}
	raw, err := a.cfg.EndpointParams.read()
	if err != nil {
		return nil, key, err
	}
	if raw == "" {
		raw = a.cfg.PublicParams
	}
	params, err := endpointParams(raw, a.cfg.PublicParams != "")
	if err != nil {
		return nil, key, err
	}
	key = sha256.Sum256([]byte(id + "\x00" + secret + "\x00" + raw))
	return &clientcredentials.Config{ClientID: id, ClientSecret: secret, TokenURL: a.cfg.TokenURL, Scopes: a.scopes, EndpointParams: params, AuthStyle: a.style}, key, nil
}

func (a *oauthClient) access(ctx context.Context) (*oauth2.Token, error) {
	select {
	case a.gate <- struct{}{}:
		defer func() { <-a.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	cfg, identity, err := a.credentials()
	if err != nil {
		a.failures.Add(1)
		return nil, err
	}
	if a.fingerprint == identity && a.token.Valid() {
		return a.token, nil
	}
	a.requests.Add(1)
	token, err := cfg.Token(context.WithValue(ctx, oauth2.HTTPClient, a.client))
	// An oauth2.RetrieveError can include the server's response body.
	// Neither it nor the token response may enter the queue or diagnostics.
	if err != nil || token == nil || token.AccessToken == "" || len(token.AccessToken) > 64<<10 || !strings.EqualFold(token.Type(), "Bearer") || !httpguts.ValidHeaderFieldValue(token.AccessToken) || strings.ContainsAny(token.AccessToken, " \t") || !token.Expiry.IsZero() && !token.Expiry.After(time.Now()) {
		a.failures.Add(1)
		return nil, errors.New("OAuth2 token exchange failed")
	}
	// Retain only the minimum bearer token state needed for reuse.
	a.token = &oauth2.Token{AccessToken: token.AccessToken, TokenType: "Bearer", Expiry: token.Expiry}
	a.fingerprint = identity
	return a.token, nil
}

// A late 401 for an old token must not discard a newer generation.
func (a *oauthClient) invalidate(ctx context.Context, token *oauth2.Token) {
	select {
	case a.gate <- struct{}{}:
		if a.token == token {
			a.token = nil
		}
		<-a.gate
	case <-ctx.Done():
	}
}
