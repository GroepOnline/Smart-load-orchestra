# Runbook: chef-server observability (M0)

Scope: the M0 readiness signals served by `chef-server --listen <addr>` —
`/healthz`, `/readyz`, `/metrics`, structured JSON logging, W3C Trace
Context propagation and the opt-in pprof admin listener. All knobs are
Class-B/C inputs (env vars or CLI flags); the code hardcodes no endpoints,
DSNs or timeouts.

## Endpoints

| Endpoint | Semantics | Success | Failure |
|---|---|---|---|
| `GET /healthz` | Liveness: process is up, lists active planes | `200 {"status":"ok","planes":[...]}` | n/a (any HTTP response means alive) |
| `GET /readyz` | Readiness: runs every configured `CheckFunc` | `200 {"status":"ok","checks":{"<name>":"ok"}}` | `503 {"status":"unavailable","checks":{"<name>":"<err>"}}` |
| `GET /metrics` | Prometheus/OpenMetrics 0.0.4 text exposition | `200 text/plain; version=0.0.4` | n/a |

M0 registers one readiness check (`planes`, re-validates the `--planes` set).
Later milestones add checks (e.g. Valkey PING) through `observability.Check`.

## Metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `chef_orchestrator_build_info` | gauge | `version` | always `1`; build stamp |
| `chef_orchestrator_plane_active` | gauge | `plane` | `1` per configured plane |
| `chef_orchestrator_readiness` | gauge | `check` | per-check readiness at scrape time (`1` ok / `0` failing) |
| `chef_orchestrator_http_requests_total` | counter | `code`, `method`, `path` | requests by route + status |
| `chef_orchestrator_http_request_duration_seconds` | histogram | `code`, `method`, `path`, `le` | request latency |

Scrape example:

```yaml
scrape_configs:
  - job_name: chef-server
    metrics_path: /metrics
    static_configs:
      - targets: ["chef-server.internal:8080"]

  - job_name: chef-relay
    metrics_path: /metrics
    static_configs:
      - targets: ["chef-relay.internal:8081"]
```

Alert rules live in `configs/observability/alerts.yaml` (`ChefServerDown`,
`ChefServerNotReady`, `ChefServerHighErrorRate`, `ChefServerSlowRequests`,
`ChefServerRevocationSyncStale`) and
`configs/observability/alerts-relay.yaml` (`ChefRelayDown`,
`ChefRelayScrapeError`, `ChefRelayStreamLagHigh`, `ChefRelayDLQDepthNonZero`,
`ChefRelayDeliveryFailureRateHigh`, which select `job="chef-relay"`).

## Profiling (opt-in)

Set `CHEF_PPROF_LISTEN_ADDR` (for example `127.0.0.1:6060`) to start a
**separate** admin listener that serves the standard Go pprof endpoints. The
public API listener never mounts `/debug/pprof`: CPU, heap and goroutine
profiles expose process internals, so the listener is opt-in and should be
bound to loopback or a private network with access control in front of it.

| Endpoint | Purpose |
|---|---|
| `GET /debug/pprof/` | index of available profiles |
| `GET /debug/pprof/profile?seconds=N` | CPU profile for N seconds (`30` when unset) |
| `GET /debug/pprof/heap`, `allocs`, `goroutine`, `block`, `mutex`, `threadcreate` | runtime profiles (`?debug=1` for text) |
| `GET /debug/pprof/trace?seconds=N` | execution trace |
| `GET`/`POST /debug/pprof/symbol`, `GET /debug/pprof/cmdline` | symbolization and process argv |

Example capture:

```sh
go tool pprof -http=127.0.0.1:0 \
  'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'
go tool pprof 'http://127.0.0.1:6060/debug/pprof/heap'
```

The admin listener keeps its write timeout unset so long captures are not cut
off; `CHEF_HTTP_READ_HEADER_TIMEOUT_MS` and `CHEF_HTTP_IDLE_TIMEOUT_MS` still
apply. The sampling hooks are Class-C knobs:

| Env | Effect |
|---|---|
| `CHEF_PPROF_MUTEX_FRACTION` | record mutex contention on 1/N events (unset/`0` = runtime default) |
| `CHEF_PPROF_BLOCK_RATE` | record a goroutine block event every N events (unset/`0` = off) |
| `CHEF_PPROF_MEM_PROFILE_RATE` | sample one heap allocation per N bytes (unset/`0` = runtime default) |

Negative or non-numeric values fail startup. Profiling is disabled entirely
when `CHEF_PPROF_LISTEN_ADDR` is empty, which is the default.

## Structured logging & scrubbing

`chef-server` writes one `log/slog` JSON record per line to stderr. Keys are
normalized (lowercase, `-`/`_`/`.`/` ` stripped) and any key containing
`token`, `secret`, `password`, `authorization`, `apikey`, `dsn`,
`privatekey`, `jwt` or `cookie` is replaced by `[REDACTED]` — recursively
inside groups and `slog.Any` map values. Per-request logs carry `method`,
`path`, `status`, `duration` and `trace_id`.

## Trace Context

Every response carries a `traceparent` header (`00-<trace-id>-<span-id>-<flags>`):

- Valid incoming `traceparent` → child server span on the same trace id; the
  `tracestate` header is propagated; the sampled flag is preserved.
- Missing or invalid `traceparent` → new root trace (`sampled` set).

When `OTEL_EXPORTER_OTLP_ENDPOINT` is set, a positive
`CHEF_OTLP_EXPORT_TIMEOUT_MS` is required so every outbound export request has
an explicit per-request deadline. Finished spans are posted to
`<endpoint>/v1/traces` as OTLP/HTTP JSON via `internal/httpclient`
(`User-Agent: chefgroep-exec-server/<version>`). Export is queued
non-blocking; a full queue drops spans (see `Dropped()`). Spans on 5xx are
exported with OTLP status `ERROR`.

## Configuration

| Input | Type | Effect |
|---|---|---|
| `--listen` / `CHEF_LISTEN_ADDR` | flag / env | listen address; empty = validate planes and exit 0 (M0 default) |
| `--planes` | flag | `control,node,telemetry` default |
| `--log-level` / `CHEF_LOG_LEVEL` | flag / env | `debug\|info\|warn\|error` (default `info`) |
| `CHEF_METRICS_DURATION_BUCKETS` | env | comma-separated histogram bounds in seconds |
| `CHEF_HTTP_READ_HEADER_TIMEOUT_MS`, `CHEF_HTTP_READ_TIMEOUT_MS`, `CHEF_HTTP_WRITE_TIMEOUT_MS`, `CHEF_HTTP_IDLE_TIMEOUT_MS` | env | server timeouts (ms); unset = no timeout, matching the no-hardcoded-Class-C doctrine |
| `CHEF_HTTP_SHUTDOWN_TIMEOUT_MS` | env | graceful-drain cap (ms); unset = unbounded drain |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | env (Class B) | OTLP/HTTP base URL; unset = tracing stays in-process (when set, requires positive `CHEF_OTLP_EXPORT_TIMEOUT_MS`) |
| `CHEF_OTLP_EXPORT_TIMEOUT_MS` | env | per-request OTLP export timeout (ms); required (`> 0`) when `OTEL_EXPORTER_OTLP_ENDPOINT` is set; unset or `0` is valid when OTLP export is disabled |
| `CHEF_PPROF_LISTEN_ADDR` | env (Class B) | dedicated pprof admin listener (e.g. `127.0.0.1:6060`); unset = profiling disabled |
| `CHEF_PPROF_MUTEX_FRACTION`, `CHEF_PPROF_BLOCK_RATE`, `CHEF_PPROF_MEM_PROFILE_RATE` | env | runtime sampling hooks; non-negative integers, unset/`0` keeps the runtime default |

## Triage

1. **`ChefServerDown`** — is the process alive? `curl -sf http://<host>/healthz`.
   Check stderr logs for `chef-server listening` / `chef-server stopped`.
2. **`ChefServerNotReady`** — `curl -s http://<host>/readyz | jq .checks` shows
   the failing check by name; verify that dependency (e.g. Valkey or
   `revocation_sync`) first.
3. **`ChefServerRevocationSyncStale`** — the local auth revocation mirror is
   either unhydrated after startup or has failed background epoch polling past
   `auth.revocation_stale_threshold_ms`. Check Valkey connectivity,
   `{auth}:revocation:*` ACL permissions, and `chef_orchestrator_revocation_sync_errors_total`.
4. **`ChefServerHighErrorRate`** — correlate `5xx` requests in logs by
   `trace_id`; if OTLP is configured, look up the same trace id in the
   collector. Recurring firing alerts are also aggregated into GitHub issues by
   the [error-to-insight pipeline](error-to-insight.md) when an Alertmanager
   receiver forwards them.
5. **Log flooded with secrets?** — the scrubber redacts on *key name*; if a
   new field shape leaks, extend `sensitiveFragments` in
   `internal/observability/logging.go` and add a regression test.
6. **`ChefRelayDown` / `ChefRelayScrapeError`** — verify the `chef-relay`
   scrape target (`job_name: chef-relay` on `:8081/metrics`) is reachable via
   `curl -sf http://<host>:8081/healthz` and `curl -sf http://<host>:8081/readyz`.
   For `ChefRelayScrapeError`, check Valkey connectivity and `acl_relay`
   permissions for `XINFO GROUPS` / `HLEN`. For `ChefRelayStreamLagHigh`,
   `ChefRelayDLQDepthNonZero`, or `ChefRelayDeliveryFailureRateHigh`, follow
   [dlq-503-replay.md](dlq-503-replay.md).

## Rollback

The surface is additive and opt-in: `--listen` unset (or `CHEF_LISTEN_ADDR`
empty) restores exact M0 behavior — validate planes, print nothing, exit 0.
To disable only tracing export, unset `OTEL_EXPORTER_OTLP_ENDPOINT`; metrics
and health keep working with zero external dependencies.
