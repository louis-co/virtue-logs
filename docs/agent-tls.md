# TLS for ovagent listeners

Use these settings for incoming HTTP and OTLP gRPC. [Remote write](agent.md) and [syslog](sources/system.md) have separate TLS settings. The [vlagent flag reference](https://docs.victoriametrics.com/victorialogs/vlagent/#enterprise-flags) lists the mTLS and automatic certificate flags in its enterprise section. The v1.57.0 community binary references them in its TLS help but does not expose them directly.

## Give each listener its own client CA

Add these flags to an agent with an existing remote write destination. The first two listeners each require a client certificate. The third uses HTTPS with ordinary server authentication.

```sh
-httpListenAddr=127.0.0.1:9429,127.0.0.1:9430,127.0.0.1:9431 \
-tls -tlsMinVersion=TLS13,TLS12,TLS12 \
-tlsCertFile=/run/a.crt,/run/b.crt,/run/c.crt \
-tlsKeyFile=/run/a.key,/run/b.key,/run/c.key \
-mtls=true,true,false -mtlsCAFile=/run/clients-a.pem,/run/clients-b.pem,
```

- Supply one value to reuse it across applicable listeners, or one position per address using commas or repeated flags. A bare `-mtls` requires a verified client on **every** listener. Each enabled position requires TLS.
- A configured client CA bundle replaces system trust for that listener. An omitted or empty CA position on an mTLS listener uses the system roots. Use dedicated CA files to limit which clients can connect. Leave the CA position empty where mTLS is off.
- The minimum TLS version defaults to 1.2. Set `-tlsMinVersion=TLS13` for TLS 1.3. Omit `-tlsCipherSuites` if any HTTPS listener requires TLS 1.3.
- New handshakes reload the server chain, private key and configured client CA. An unreadable file, invalid key pair or bundle without usable roots blocks new connections to that listener until repaired. Existing connections keep their negotiated identities. mTLS disables session resumption.
- The separate OTLP gRPC listener uses the first position, including the first client CA, and negotiates HTTP/2. Put the protected HTTPS listener first. With HTTP disabled, gRPC can use one explicit certificate and key.

All HTTP listeners serve the same routes. To add cleartext alongside HTTPS, use a separate loopback address or private Unix socket and explicitly select its position, for example `-tls=true,false -mtls=true,false`. Keep the cleartext endpoint private. It exposes ingestion as well as probes. The agent rejects wildcard or external cleartext HTTP binds in mixed mode and restricts any cleartext gRPC bind in that mode to loopback. HSTS requires TLS on all listeners. Keep authentication and network restrictions in place even with TLS.

## Probe all listeners

The probe verifies each server and sends its own matching client identity. Pass the same address order, TLS booleans, path prefix and PROXY protocol settings as the server. For the example above, use the DNS names on the three certificates.

```sh
ovagent -healthcheck \
  -httpListenAddr=127.0.0.1:9429,127.0.0.1:9430,127.0.0.1:9431 -tls \
  -healthcheck.serverName=a.example.test,b.example.test,c.example.test \
  -healthcheck.caFile=/run/server-ca.pem \
  -healthcheck.certFile=/run/probe-a.crt,/run/probe-b.crt, \
  -healthcheck.keyFile=/run/probe-a.key,/run/probe-b.key,
```

A single probe identity applies to all HTTPS listeners. Use empty positions to omit the identity on specific listeners. Pair the certificate and key at each position. A failed certificate check or unhealthy response fails the whole probe.

## Automatic certificates

Enabling automatic issuance authorizes the agent to accept the [Let's Encrypt subscriber agreement](https://letsencrypt.org/repository/) and contact its production service. Use only public DNS names you control. Replace the reserved names and paths in this example. Route public TCP port 443 to the agent's HTTPS listener with SNI and ALPN intact. This example assumes TCP passthrough to local port 9443.

```sh
-httpListenAddr=127.0.0.1:9443 -tls \
-tlsAutocertHosts=relay.example.test,logs.example.test \
-tlsAutocertEmail=operator@example.test \
-tlsAutocertCacheDir=/var/lib/ovagent-private/acme \
-secret.flags=tlsAutocertEmail \
-mtls -mtlsCAFile=/run/clients.pem
```

Omit explicit server certificate and key flags. Supply a contact email and one or more DNS names, comma-separated or repeated. The allowlist applies to all HTTPS listeners and gRPC. The agent rejects missing or unlisted SNI, wildcards, IP literals and names with ports. HTTP headers cannot add names. Each listener retains its own client trust and minimum TLS version.

The first allowed application handshake can trigger issuance, including a probe with `-healthcheck.serverName=relay.example.test`. Send TLS-ALPN-01 validation traffic to HTTPS. Only an isolated `acme-tls/1` challenge can proceed without the application client certificate on an mTLS listener. gRPC rejects challenges. No extra HTTP port is needed.

Protect the optional cache with mode `0700` in a trusted parent directory. It holds private keys. Without persistent storage, restarting can trigger fresh issuance and consume CA rate limits. See [automatic certificates](acme.md) for routing, renewal and troubleshooting.
