// Package control implements the transport-neutral Plane 1 Control Plane
// application service: CRUD, RFC 9110 ETag preconditions, 2-phase
// Idempotency-Key saga, dry-run validation, dispatch and dedupe policies,
// SyncProposal approval, ApprovalPolicy gating, ILB rule evaluation, and
// ConfigBundle export/import.
//
// Subpackage boundaries:
//   - internal/control/triggers: Valkey Streams event-trigger consumer, config,
//     DLQ handling, and Prometheus metrics, re-exported at the root facade.
//   - Planned extractions behind root facades: approvals, ilb, scheduler, journal.
package control
