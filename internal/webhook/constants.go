package webhook

// Class A protocol constants for Standard Webhooks v1 outbound delivery.
// Every constant carries protocol attribution; values are never policy data.

// StandardWebhookToleranceSec is the replay window applied to webhook-timestamp
// during signature verification: messages whose attempt timestamp is more than
// this many seconds away from the verifier's clock (in either direction) are
// rejected. The Standard Webhooks specification requires timestamp freshness
// verification but leaves the exact tolerance to the implementation; every
// official library (Go, JavaScript, Python) ships a five-minute default.
//
// Class A protocol constant.
// source: https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
// checked: 2026-11-24
const StandardWebhookToleranceSec = 300

// eventJSONContentType is the media type used for Event payloads, which are
// always serialized as JSON per the Event schema.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc8259
// checked: 2026-11-24
const eventJSONContentType = "application/json"

// EventTypePing is the synthetic event type sent by outbound webhook test
// probes to verify reachability, TLS/SSRF policy, and Standard Webhooks v1
// signing without dead-lettering failures.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md
// checked: 2026-12-25
const EventTypePing = "webhook.ping"

// probeResponseSnippetBytes bounds the upstream HTTP response body snippet
// returned in synchronous probe diagnostics.
//
// Class A protocol constant.
// source: https://github.com/GroepOnline/Smart-load-orchestra/blob/main/SPEC.md
// checked: 2026-12-25
const probeResponseSnippetBytes = 512
