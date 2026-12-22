# Runbook: DLQ inspection and authorized replay (60 s downstream 503)

**Severity:** SEV2 · **Owner:** platform on-call · **Trigger:** `WebhookDestination` endpoint returns `503` for ≥ 60 s → deliveries dead-letter (`ChefRelayDLQDepthNonZero` or `ChefRelayDeliveryFailureRateHigh` in `configs/observability/alerts-relay.yaml`).

## Background

Outbound webhooks use **Standard Webhooks v1** (`standard-webhooks` library,
signatures verifiable by receivers; 300 s timestamp tolerance is a Class-A
constant). Failed deliveries retry per the destination policy, then land in
the DLQ. A 60 s downstream outage is the canonical drill: events must
dead-letter cleanly, be inspectable, and replay **only with operator
authorization** — replay is a mutation with real-world side effects.

## Durability and legacy cutover boundary

`cmd/chef-relay` bridges pending outbox rows into the shard stream and removes
those rows in one pinned single-slot Lua transition; DLQ put, retry-update and
delete are likewise pinned scripts with WAITAOF evidence. Do not repair these
paths with direct unpinned `XADD`, `HSET` or `HDEL` commands.

The pre-relay tenant-wide durable replay hash `{tenant:webhook-dlq}:deadletters`
is superseded and is intentionally not migrated into per-subscription
`{dlq:<subId>}` keys. On exact pre-relay `main` there was no outbound webhook
producer wired to write that legacy hash through a product path: the control
plane constructed the dispatcher only as the replay port, while signing-secret
backing returned unavailable for referenced secrets. Residual legacy entries
are therefore test/manual state rather than canonical production DLQ data.
Before first activation, verify the legacy key is absent or empty; do not
replay or import it through the new per-subscription endpoint.

## Inspection

1. Identify the DLQ depth per destination:
   - Alerts: `configs/observability/alerts-relay.yaml` fires
     `ChefRelayDLQDepthNonZero` (labeled by `subscription`) when
     `chef_relay_dlq_depth{subscription="<subId>"} > 0` for > 5 m, and
     `ChefRelayDeliveryFailureRateHigh` (labeled by `subscription`) when
     non-`ok` `chef_relay_deliveries_total` outcomes (`retryable_dlq`,
     `permanent_error`) exceed 10 % over 5 m.
   - Store: DLQ entries live under the webhook destination's Redis keys
     (hash-tagged per destination id) — query depth and oldest-entry age.
   - CLI / API: inspect oldest-first entries without opening Valkey directly:
     ```bash
     chef-cli dlq list <subId>
     # or paginate / fetch all pages:
     chef-cli dlq list <subId> --limit 25
     chef-cli dlq list <subId> --all
     ```
     (`GET /v1/telemetry/dlq/{subId}`, requires `scopes.read`). Each entry returns
     redacted metadata (`event_id`, `event_type`, `status_code`, `attempts`,
     `first_failed_at`, `last_failed_at`, `payload_sha256`, `payload_bytes`) and
     never exposes raw payload bytes or `SecretRefs`.
   - Logs: `webhook delivery dead-lettered` events carry `destination_id`,
     `event_id`, `attempt_count`, last status code.
2. Sample entries from `chef-cli dlq list <subId>`: confirm `503` (or the actual
   downstream status), the event type, and `payload_sha256`. Do **not** paste
   payloads containing secrets into tickets — reference `event_id` and
   `payload_sha256` only.
3. Check the downstream service's own health before replaying: if it is
   still 503, replay now just re-fails.

## Decision gate (required before any replay)

Replay is authorized only when **all** hold:

- [ ] Downstream endpoint is healthy (probe returns `2xx`/`204`).
- [ ] The events are still relevant (not superseded by newer state — check
      `Event` entity revision vs. current entity `revision`/`ETag`).
- [ ] A human operator has explicitly approved the replay set in the incident
      channel; record approver + timestamp.
- [ ] Replay volume is bounded (start with the oldest 10, verify, then batch).

## Replay procedure

Dead-letter entries are written by `cmd/chef-relay` (running under the
least-privilege `acl_relay` Valkey role) into per-subscription hash-tagged keys
`{dlq:<subId>}`. Authorized replays execute in the Telemetry Plane
(`cmd/chef-server --planes=telemetry`, under `acl_telemetry`) using the shared
`EntityStore` + `internal/auth.Resolver` secret adapter (`env`, root-confined
`file` via `CHEF_SECRET_FILE_ROOT`, or pluggable custom backends such as
`vault` / `kms_envelope`) with fail-closed `allowed_bindings` enforcement.

1. Preview the oldest bounded batch before sending any replay mutations:
   ```bash
   chef-cli dlq replay <subId> --oldest 10 --dry-run
   ```
   After incident-channel approval, replay the oldest batch with automatic
   per-event `Idempotency-Key` headers. By default, `--on-error=stop-permanent-4xx`
   halts immediately on permanent `4xx` rejections (`400`, `401`, `403`, `422`,
   etc.) while continuing past retryable `408`, `429`, and `5xx` failures:
   ```bash
   chef-cli dlq replay <subId> --oldest 10
   ```
   Supported `--on-error` policies:
   - `stop-permanent-4xx` (default): halt on permanent `4xx` rejections, continue past retryable `408`, `429`, `5xx`, and transport errors.
   - `stop-any-4xx`: halt on any `4xx` status, including `408` and `429` (equivalent to the legacy `--stop-on-4xx=true` alias).
   - `stop-all`: halt on the first failure of any kind (`4xx`, `5xx`, or transport error).
   - `continue`: attempt every entry in the batch regardless of HTTP or transport failures (equivalent to `--stop-on-4xx=false`).
   To replay one specific delivery ID from an incident ticket:
   ```bash
   chef-cli dlq replay <subId> --event-id <eventId>
   ```
   Under the hood, `chef-cli dlq replay` calls `POST /v1/telemetry/dlq/{subId}/replay`
   with an operator credential that has a configured `scopes.approve` permission.
   The normal write scope is not enough. The API scope check does not replace the
   incident approval above. Each request sends `Content-Type: application/json`,
   a unique `Idempotency-Key`, and the body `{"event_id":"<event-id>"}`. If a
   transport error makes the result uncertain, retry the same event using the
   printed `--event-id` and `--idempotency-key` hint. The server re-resolves
   active signing secrets from `SecretRef` entities and re-signs using Standard
   Webhooks v1 with a fresh timestamp while preserving `webhook-id`.
2. Replay response semantics and structured failure metadata:
   - `202 Accepted`: downstream returned `2xx`; the entry is automatically
     deleted from `{dlq:<subId>}` and recorded in the CLI batch report with
     `"status":"accepted"`.
   - `503 Service Unavailable` (`code: "ERR_SERVICE_UNAVAILABLE"`,
     `failure_class: "downstream_retryable"`, `retryable: true`, optional
     `downstream_status`): downstream returned a retryable status (`5xx`,
     `429`, `408`) or hit a transport timeout / open circuit breaker. The
     entry's attempt count and `last_failed_at` are updated and the entry is
     retained in `{dlq:<subId>}`. `--stop-on-4xx` continues draining remaining
     entries.
   - `404 Not Found` (`code: "ERR_NOT_FOUND"`, `failure_class: "not_found"`,
     `retryable: false`): the entry is no longer in `{dlq:<subId>}` (for
     example, already drained by a concurrent operator or worker). Under
     `--stop-on-4xx`, `chef-cli` logs an already-drained warning to `stderr`,
     records `"status":"not_found"` and increments `not_found` in the JSON
     report, and continues draining remaining entries instead of halting.
   - `422 Unprocessable Entity` (`code: "ERR_UNPROCESSABLE"`,
     `failure_class: "downstream_rejected"`, `retryable: false`,
     `downstream_status`): downstream permanently rejected the delivery (for
     example `400`, `401`, `403`, `404`, `422`, or an unfollowed `3xx`
     redirect). `--stop-on-4xx` halts immediately with `"stopped_on_4xx":true`.
   - `400 Bad Request` (`code: "ERR_BAD_REQUEST"`,
     `failure_class: "invalid_endpoint"`, `retryable: false`): destination URL
     failed endpoint validation or SSRF policy. `--stop-on-4xx` halts
     immediately.
   - `500 Internal Server Error` (`code: "ERR_INTERNAL"`,
     `failure_class: "internal_error"`, `retryable: false`): internal replay
     or store error without exposing secrets or raw downstream response bodies.
   Each item in the `chef-cli dlq replay --oldest` JSON report (`results[]`)
   surfaces `status`, `status_code`, `code`, `failure_class`,
   `downstream_status` (when a downstream HTTP response was received), and
   `retryable` parsed directly from the RFC 9457 `Problem` response.
3. Replay oldest-first in small batches; watch downstream `2xx` rate and
   `chef_relay_dlq_depth{subscription="<subId>"}` on `chef-relay`'s `/metrics`.
4. Reuse an idempotency key only for the same subscription and request
   body. A different subscription returns `422 ERR_IDEMPOTENCY_MISMATCH`.
   During an upgrade, keys recorded before subscription binding may also
   return this error until their TTL expires. Check the original delivery
   before retrying. Receivers must tolerate duplicate `webhook-id`/`event_id`.
   If the destination lacks idempotency keys, replay only events whose
   effect is still needed.
5. After drain: confirm `chef_relay_dlq_depth{subscription="<subId>"} == 0`
   (or only intentionally-retained entries), and log replay counts per
   `destination_id`.

## Verification

- [ ] DLQ depth returns to baseline; oldest-entry age resets
- [ ] No `503` recurrence for ≥ 5 min post-replay
- [ ] Downstream acknowledges replayed events (its own delivery log)
- [ ] Incident timeline records: outage window, DLQ count, replay approval,
      replay count, residual failures

## Escalation

If replay fails with `422` (`failure_class: "downstream_rejected"`, inspect
`downstream_status`, e.g. `401` signature mismatch or `400`/`422` schema
rejection) or `400` (`failure_class: "invalid_endpoint"`), stop — the problem
is payload compatibility, signing configuration, or endpoint policy, not
availability. Escalate to the webhook-destination owner; do not retry-loop.
By contrast, `404` (`ERR_NOT_FOUND` / `failure_class: "not_found"`) indicates
an already-drained entry during concurrent recovery and does not require
halting the batch, while `503` (`failure_class: "downstream_retryable"`,
`retryable: true`) indicates continuing downstream availability/rate-limit
pressure.
