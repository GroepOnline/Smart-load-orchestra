// Package observability provides the M0 readiness signals for chef-server:
// slog-based structured JSON logging with secret scrubbing, a zero-dependency
// Prometheus/OpenMetrics text exposition, W3C Trace Context propagation with
// optional OTLP export, /healthz + /readyz health endpoints, and an opt-in
// pprof admin handler with runtime sampling hooks.
//
// All configuration arrives through constructor parameters (Class-B/C inputs
// supplied by cmd/chef-server); this package hardcodes no endpoints, DSNs,
// tokens or timeouts.
package observability
