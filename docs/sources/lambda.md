# Datadog Lambda extension

The [process test](../../tests/senders/lambda_process_test.go) runs the released [Datadog Lambda extension v107](https://github.com/DataDog/datadog-lambda-extension/releases/tag/v107) against a local simulation of one on-demand invocation. The extension constructs and compresses its own requests. The function events, runtime and account identifiers are synthetic. No AWS account, hosted Lambda function, Datadog account or cloud credentials are involved.

**All four cases passed** in a Linux ARM64 guest with only loopback networking on 2026-12-25 UTC. Each case stored five distinct events in its own tenant. Both relay cases first confirmed that an unauthenticated probe received 401. The extension then authenticated to `ovagent` with its synthetic `DD-API-KEY`, and the relay forwarded the logs to `/insert/multitenant/native`.

| Gateway destination | Tenant | Log responses | Rows |
| --- | --- | --- | --- |
| Server | 71:55 | 202 | 5 |
| Server with retry | 71:56 | 503 → 202 | 5 |
| Authenticated relay | 71:57 | 202 | 5 |
| Authenticated relay with retry | 71:58 | 503 → 202 | 5 |

## What the test checks

The mock [Extensions API](https://docs.aws.amazon.com/lambda/latest/dg/runtimes-extensions-api.html) issues a registration ID and requires it on subsequent requests. It checks the [Telemetry API](https://docs.aws.amazon.com/lambda/latest/dg/telemetry-api.html) subscription for schema `2022-12-13`, platform and function events, and the expected HTTP destination. The test maps `http://sandbox:8999/` directly to IPv4 loopback. It never contacts a host supplied by the extension.

After `INVOKE`, the test posts a batch containing `platform.initStart`, `platform.start`, a UTF-8 function log, a structured warning with a custom tag, and `platform.runtimeDone`. It requires all five rows to be queryable before releasing `SHUTDOWN`, then checks a clean process exit and the final row count.

The extension sends a zstd-compressed JSON array to `POST /api/v2/logs` with `DD-Protocol: agent-json`. A loopback gateway adds tenant headers without rewriting the body. In retry cases it returns 503 before forwarding the first batch, then checks that the extension resends the same compressed bytes. The receiver must acknowledge the batch with 202, report five accepted events in total and leave the default tenant empty.

The [v107 log structure](https://github.com/DataDog/datadog-lambda-extension/blob/v107/bottlecap/src/logs/lambda/mod.rs) places epoch milliseconds in **`message.timestamp`**. The test compares the five distinct input times to the decoded HTTP payload and stored `_time` values. It also checks the request ID, function ARN, hostname, `lambda` source, service stream, environment, status and extracted tag. The [processor](https://github.com/DataDog/datadog-lambda-extension/blob/v107/bottlecap/src/logs/lambda/processor.rs) moves the warning’s `ddtags` into the log tags and keeps the remaining JSON as the message string.

## Reproduce in a disposable guest

Use the standard Linux ARM64 [Datadog container image](https://docs.datadoghq.com/serverless/aws_lambda/instrumentation/python/) `public.ecr.aws/datadog/lambda-extension:107`. The release was retrieved anonymously over HTTPS. The tag and digest fetches of the index matched. The ARM64 manifest, config and layer were checked against their parent descriptors, and the decompressed tar against the config’s diff ID. The final file hash is locally computed. These checks do not establish a separate publisher signature.

| Artifact | SHA-256 |
| --- | --- |
| Image index | `c75954ebd65ed72e55aa55faabd75bfc20a611411554a968a2fe27b24c7cddc6` |
| Linux ARM64 manifest | `23290314ba31dcdba4e8192420744e03ced36b2869d7050e8d8062b13dc2f5a3` |
| Compressed layer | `ab454850c927c59d0ffdcb77766714879d50f3891960b4cc7171bd5221b324c7` |
| `/opt/extensions/datadog-agent` | `57147e3a6782938d78f6b3f2e0c9f9d1c41ba5659e3c21e0147a25dccfad8d9c` |

Build the test and receivers from the repository root, then stage them with the verified extension in a clean Linux ARM64 guest with glibc. The extension binds [fixed ports](https://github.com/DataDog/datadog-lambda-extension/blob/v107/bottlecap/tests/common/port_guard.rs), including wildcard listeners. Keep only loopback up, reserve TCP 8124, 8126 and 8999 and UDP 8125, and run the test serially. Keep other agents, existing configuration, credentials and real workload data out of this guest.

```sh
export GOOS=linux GOARCH=arm64 CGO_ENABLED=0 GOMAXPROCS=2
go test -c -o senders.test ./tests/senders
go build -o open-vlogs ./cmd/open-vlogs
go build -o ovagent ./cmd/ovagent
```

Run this inside the guest from the directory containing all four executables.

```sh
OPEN_VLOGS_TEST_DATADOG_LAMBDA="$PWD/datadog-agent" \
OPEN_VLOGS_TEST_SERVER="$PWD/open-vlogs" \
OPEN_VLOGS_TEST_OVAGENT="$PWD/ovagent" \
  ./senders.test -test.v -test.run '^TestReleasedDatadogLambda$'
```

Omit `OPEN_VLOGS_TEST_OVAGENT` to run only the direct cases. The test creates its own dummy marker. An all-zero value was parsed as a number and prevented delivery with v107, so the test uses letters. It selects HTTP/1.1 and end-of-invocation flushing, directs the log endpoint to the gateway and discards unrelated signals locally. See Datadog’s [process harness](https://github.com/DataDog/datadog-lambda-extension/blob/v107/bottlecap/tests/common/bottlecap_process.rs) and [lifecycle test](https://github.com/DataDog/datadog-lambda-extension/blob/v107/bottlecap/tests/lifecycle_contract_test.rs).

This coverage excludes hosted deployment, managed instances, runtime wrappers, network TLS, metrics and trace delivery. The 503 occurs before a write. A lost response after commit could still cause duplicate delivery.
