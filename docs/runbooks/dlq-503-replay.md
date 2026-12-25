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
   - CLI / API: inspect oldest-first entries without opening Valkey directly
     (in split-plane deployments export `CHEF_TELEMETRY_ENDPOINT` to target the
     Plane 3 Telemetry server or pass `--endpoint`; in combined-plane
     deployments `chef-cli` falls back to `CHEF_CONTROL_ENDPOINT` when
     `CHEF_TELEMETRY_ENDPOINT` is unset):
     ```bash
     # Split-plane deployments only (omit for single-process combined-plane):
     export CHEF_TELEMETRY_ENDPOINT=http://127.0.0.1:8082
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

1. Ensure `CHEF_TELEMETRY_ENDPOINT` points to the Telemetry Plane (Plane 3)
   base URL in split-plane deployments (or pass `--endpoint`; single-process
   combined-plane deployments fall back to `CHEF_CONTROL_ENDPOINT`), then
   preview the oldest bounded batch before sending any replay mutations:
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
   transport error or retryable HTTP status (`408`, `429`, or `5xx`) leaves the
   delivery unconfirmed, retry the same event using the printed `--event-id` and
   `--idempotency-key` hint. The server re-resolves active signing secrets from
   `SecretRef` entities and re-signs using Standard Webhooks v1 with a fresh
   timestamp while preserving `webhook-id`.
   If a batch halts early (policy stop or `Ctrl-C` interrupt), `chef-cli` emits a
   JSON checkpoint report with `policy`, `stopped_on_4xx` / `canceled`, `skipped`,
   and `remaining_event_ids` listing unattempted events. After re-verifying the
   decision gate above, resume by replaying any interrupted in-flight event with
   its reported `idempotency_key` (`--event-id <id> --idempotency-key <key>`),
   then replaying the remaining unattempted event IDs or a fresh bounded
   `--oldest <n>` batch.
2. On `2xx` from the downstream endpoint, the entry is automatically deleted
   from `{dlq:<subId>}`. On a retryable failure (`5xx`, `429`, `408`, or
   transport timeout), the entry's attempt count and `last_failed_at` are
   updated and the entry is retained.
3. Replay oldest-first in small batches; watch downstream `2xx` rate and
   `chef_relay_dlq_depth{subscription="<subId>"}` on `chef-relay`'s `/metrics`.
4. Idempotency: receivers must tolerate duplicate `webhook-id`/`event_id`;
   if the destination lacks idempotency keys, replay only events whose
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

If replay itself fails with a permanent `4xx` (signature/contract rejection),
stop — the problem is payload compatibility, not availability. Under the default
`--on-error=stop-permanent-4xx` policy, `chef-cli` halts automatically and
records `stopped_on_4xx: true` plus `remaining_event_ids` in the JSON report.
Escalate to the webhook-destination owner; do not retry-loop.
