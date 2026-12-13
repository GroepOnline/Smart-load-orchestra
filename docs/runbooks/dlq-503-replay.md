# Runbook: DLQ inspection and authorized replay (60 s downstream 503)

**Severity:** SEV2 · **Owner:** platform on-call · **Trigger:** `WebhookDestination` endpoint returns `503` for ≥ 60 s → deliveries dead-letter.

## Background

Outbound webhooks use **Standard Webhooks v1** (`standard-webhooks` library,
signatures verifiable by receivers; 300 s timestamp tolerance is a Class-A
constant). Failed deliveries retry per the destination policy, then land in
the DLQ. A 60 s downstream outage is the canonical drill: events must
dead-letter cleanly, be inspectable, and replay **only with operator
authorization** — replay is a mutation with real-world side effects.

## Inspection

1. Identify the DLQ depth per destination:
   - Store: DLQ entries live under the webhook destination's Redis keys
     (hash-tagged per destination id) — query depth and oldest-entry age.
   - Logs: `webhook delivery dead-lettered` events carry `destination_id`,
     `event_id`, `attempt_count`, last status code.
2. Sample entries: confirm `503` (or the actual downstream status), the
   event type, and the payload hash. Do **not** paste payloads containing
   secrets into tickets — reference `event_id` only.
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

1. Use `POST /v1/telemetry/dlq/{subId}/replay` with an operator credential
   that has a configured `scopes.approve` permission. The normal write scope
   is not enough. The API scope check does not replace the incident approval
   above. Send `Content-Type: application/json`, a unique
   `Idempotency-Key` for this replay request, and the body
   `{"event_id":"<event-id>"}`. If the result is uncertain, retry the same
   request with the same key and identical body. The server re-resolves active
   signing secrets from `SecretRef` entities and re-signs using Standard
   Webhooks v1 with a fresh timestamp while preserving `webhook-id`.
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

If replay itself fails with `4xx` (signature/contract rejection), stop —
the problem is payload compatibility, not availability. Escalate to the
webhook-destination owner; do not retry-loop.
