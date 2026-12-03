// Package insight turns raw error signals into deduplicated, triage-ready
// GitHub issues.
//
// The pipeline is deliberately provider-neutral: workflow failures,
// Alertmanager webhooks, Sentry issues and structured error logs are all
// normalised into an [Event]. Events are grouped by a stable fingerprint so a
// recurring failure updates one issue with new evidence instead of opening a
// new issue per occurrence.
//
// Everything in this package is deterministic: decisions derive from the
// event payload (timestamps, IDs, links) and never from wall-clock reads.
package insight
