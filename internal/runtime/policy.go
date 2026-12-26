package runtime

import (
	"fmt"
	"strings"
)

// RuntimePolicy carries the Class-C timer, buffer and node-client limits the
// runner consumes. Every value arrives as data (PlatformPolicy document, flags
// or JSON); no timer, buffer size or transport limit is ever a Go constant.
type RuntimePolicy struct {
	HeartbeatIntervalMs     int64 `json:"heartbeat_interval_ms"`
	AcceptTTLMs             int64 `json:"accept_ttl_ms"`
	RunningLeaseTTLMs       int64 `json:"running_lease_ttl_ms"`
	ReaperIntervalMs        int64 `json:"reaper_interval_ms"`
	FailoverBudgetMs        int64 `json:"failover_budget_ms"`
	SelfFenceMarginMs       int64 `json:"self_fence_margin_ms"`
	OutputDrainTimeoutMs    int64 `json:"output_drain_timeout_ms"`
	ArtifactUploadTimeoutMs int64 `json:"artifact_upload_timeout_ms,omitempty"`
	OfflineLogBufferBytes   int64 `json:"offline_log_buffer_bytes"`
	NodeMaxResponseBytes    int64 `json:"node_max_response_bytes"`
}

// PolicyError reports every invariant a RuntimePolicy violates.
type PolicyError struct {
	Violations []string
}

func (e *PolicyError) Error() string {
	return "runtime: invalid policy: " + strings.Join(e.Violations, "; ")
}

// Validate enforces the schema minimums plus the lease-timing invariants:
//
//	running_lease_ttl_ms >= 3*heartbeat_interval_ms + failover_budget_ms
//	accept_ttl_ms         >= failover_budget_ms + heartbeat_interval_ms
//
// Every failing field minimum is reported together. The timing invariants are
// only evaluated once all minimums hold, and the comparisons are arranged so
// no int64 overflow is possible from that point on.
func (p RuntimePolicy) Validate() error {
	minimums := []struct {
		name  string
		value int64
		min   int64
	}{
		{"heartbeat_interval_ms", p.HeartbeatIntervalMs, 1},
		{"accept_ttl_ms", p.AcceptTTLMs, 1},
		{"running_lease_ttl_ms", p.RunningLeaseTTLMs, 1},
		{"reaper_interval_ms", p.ReaperIntervalMs, 1},
		{"failover_budget_ms", p.FailoverBudgetMs, 0},
		{"self_fence_margin_ms", p.SelfFenceMarginMs, 1},
		{"output_drain_timeout_ms", p.OutputDrainTimeoutMs, 1},
		{"artifact_upload_timeout_ms", p.ArtifactUploadTimeoutMs, 0},
		{"offline_log_buffer_bytes", p.OfflineLogBufferBytes, 1},
		{"node_max_response_bytes", p.NodeMaxResponseBytes, 1},
	}
	var violations []string
	for _, m := range minimums {
		if m.value < m.min {
			violations = append(violations, fmt.Sprintf("%s must be >= %d (got %d)", m.name, m.min, m.value))
		}
	}
	if len(violations) > 0 {
		return &PolicyError{Violations: violations}
	}

	leaseSpan := p.RunningLeaseTTLMs - p.FailoverBudgetMs
	if leaseSpan < 0 || p.HeartbeatIntervalMs > leaseSpan/3 {
		violations = append(violations, fmt.Sprintf(
			"running_lease_ttl_ms (%d) violates running_lease_ttl_ms >= 3*heartbeat_interval_ms + failover_budget_ms",
			p.RunningLeaseTTLMs))
	}
	if acceptSpan := p.AcceptTTLMs - p.FailoverBudgetMs; acceptSpan < p.HeartbeatIntervalMs {
		violations = append(violations, fmt.Sprintf(
			"accept_ttl_ms (%d) violates accept_ttl_ms >= failover_budget_ms + heartbeat_interval_ms",
			p.AcceptTTLMs))
	}
	if len(violations) > 0 {
		return &PolicyError{Violations: violations}
	}
	return nil
}
