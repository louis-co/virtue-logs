# Automatic HTTPS certificates

Open VLogs can obtain and renew server certificates from Let's Encrypt. The [VictoriaLogs server flags](https://docs.victoriametrics.com/victorialogs/security-and-lb/#automatic-issuing-of-tls-certificates) work on the `open-vlogs` HTTP listener. This implementation uses Go's [autocert manager](https://pkg.go.dev/golang.org/x/crypto/acme/autocert#Manager). It is off by default.

**Enabling issuance authorizes the server to accept the [Let's Encrypt subscriber agreement](https://letsencrypt.org/repository/) and contact its production service.** Use only public names you control. For private names, isolated networks or certificates managed elsewhere, use [explicit certificates and keys](operations.md#authentication-and-isolation).

## Prepare the listener

1. Configure an [access policy](operations.md#authentication-and-isolation) and network restrictions before opening the listener. TLS encrypts connections. The SNI allowlist restricts certificate selection. The policy controls access to logs, tenants and administration.
2. Route each public DNS name to this server on TCP port 443. Either bind `-httpListenAddr=:443` or forward public TCP 443 to a nonprivileged port with TLS passthrough. Keep SNI and ALPN intact. Allow outbound HTTPS to the certificate authority.
3. Provision a dedicated, persistent, writable directory owned by the server user with mode `0700`. Keep it outside the log storage path and log backups. The directory stores private certificate and ACME account keys. Protect it as a secret.

This example assumes TCP passthrough to port 9443 and an existing policy with environment-backed credentials. Replace the reserved example names, email and local paths before deployment.

```sh
open-vlogs \
  -httpListenAddr=:9443 -tls \
  -tlsAutocertHosts=logs.example.test,archive.example.test \
  -tlsAutocertEmail=operator@example.test \
  -tlsAutocertCacheDir=/var/lib/open-vlogs-private/acme \
  -secret.flags=tlsAutocertEmail \
  -auth.file=/etc/open-vlogs/access.json \
  -storageDataPath=/var/lib/open-vlogs \
  -demo.disable -internalinsert.disable -internalselect.disable
```

- `-tlsAutocertHosts` accepts a comma-separated list or repeated flags. Use explicit DNS names. The server normalizes case, internationalized names and a final dot. It rejects wildcards, IP literals, ports, missing SNI and unlisted names, including previously cached ones.
- `-tlsAutocertEmail` requires one contact address. `-secret.flags=tlsAutocertEmail` masks the address in the flags endpoint.
- `-tlsAutocertCacheDir` is optional. The server creates a missing directory and checks for private permissions, regular private files and write access. Use a trusted parent directory and a separate cache per issuing server. Without persistence the first client after a restart triggers fresh issuance and can run into [CA rate limits](https://letsencrypt.org/docs/rate-limits/).
- Omit `-tlsCertFile` and `-tlsKeyFile` on the automatic server. The usual `-tlsMinVersion` and TLS 1.2 `-tlsCipherSuites` settings apply. Explicit server certificate mode still reloads the configured files on new handshakes.

## Validation, renewal and client authentication

The first application handshake for an allowed name loads a cached certificate or starts issuance. The manager schedules renewal for certificates in use. Starting a process alone does not establish that validation works. The initial connection may time out before issuance finishes.

[Let's Encrypt validates the name](https://letsencrypt.org/docs/challenge-types/#tls-alpn-01) on the public HTTPS port using [TLS-ALPN-01](https://www.rfc-editor.org/rfc/rfc8737.html#section-3). The challenge must reach the issuing process. No HTTP listener on port 80 or DNS automation is required. There is no distributed coordination between replicas. If a load balancer cannot route validation to the right instance, terminate TLS at a managed edge or distribute explicit certificates.

With `-mtls`, every application client needs a verified certificate. Add `-mtlsCAFile=/etc/open-vlogs/client-ca.pem` to trust a dedicated client CA. New handshakes reload that file and fail if it is unreadable or invalid. Existing connections retain their negotiated identity. A validation peer can negotiate only `acme-tls/1` without a client certificate. It receives a challenge certificate and cannot send HTTP requests to the application. Mixing the validation and application protocols fails the handshake.

The separate OTLP gRPC listener uses the first HTTP address’s TLS configuration. It rejects validation attempts. Always route the port 443 challenge to the HTTP listener. [Syslog TLS](sources/system.md) is configured separately.

## Check readiness

Use a configured DNS name as SNI and verify that name against the server certificate while connecting over loopback.

```sh
open-vlogs -healthcheck -tls -httpListenAddr=127.0.0.1:9443 \
  -healthcheck.serverName=logs.example.test
```

For mutual TLS, add `-healthcheck.certFile=/run/client/probe.crt -healthcheck.keyFile=/run/client/probe.key` to the **probe**. Multiple listeners share the issuer and can set [independent client verification policies](listeners.md#tls-per-address). Use `-healthcheck.caFile` for a private server CA and match any `-http.pathPrefix`. Override default container probes when changing ports, TLS or authentication. A readiness probe with an allowed name can trigger issuance. Ensure the port 443 route works before relying on that probe to admit the instance.

If validation fails, inspect the DNS records, TCP forwarding, ALPN passthrough, application listener logs and cache permissions before retrying. Repeated restarts or cache deletion can consume the CA's issuance budget.

## Local verification

```sh
go test -race ./internal/certificates ./cmd/open-vlogs \
  -run 'Autocert|IssueAndRenew|PersistAndRestrict|ChallengeAndApplication'
```

The tests use a temporary loopback ACME authority, synthetic identities and real TLS sockets. They exercise registration, validation, issuance, renewal, restart, allowlist changes, client verification and name-aware probes. The mock trusts its own test client's account envelope. Public DNS, external certificate issuance and operator network routing remain deployment checks.
