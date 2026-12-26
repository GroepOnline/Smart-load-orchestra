package runtime

import (
	"fmt"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Capacity mirrors the capacity object shared by Enrollment and Heartbeat.
type Capacity struct {
	CPUMillis   int64 `json:"cpu_millis"`
	MemoryBytes int64 `json:"memory_bytes"`
	DiskBytes   int64 `json:"disk_bytes,omitempty"`
}

// Heartbeat is the POST /v1/node/{sysId}/heartbeat request body.
type Heartbeat struct {
	Capacity       Capacity `json:"capacity"`
	AvailableSlots int64    `json:"available_slots"`
}

// validate mirrors the node-v1 Heartbeat schema minimums (cpu_millis >= 1,
// memory_bytes >= 1, disk_bytes >= 0, available_slots >= 0) so a runner with
// nonsensical capacity fails locally instead of after a 422 round trip.
func (h Heartbeat) validate() error {
	switch {
	case h.Capacity.CPUMillis < 1:
		return fmt.Errorf("runtime: heartbeat cpu_millis must be >= 1 (got %d)", h.Capacity.CPUMillis)
	case h.Capacity.MemoryBytes < 1:
		return fmt.Errorf("runtime: heartbeat memory_bytes must be >= 1 (got %d)", h.Capacity.MemoryBytes)
	case h.Capacity.DiskBytes < 0:
		return fmt.Errorf("runtime: heartbeat disk_bytes must be >= 0 (got %d)", h.Capacity.DiskBytes)
	case h.AvailableSlots < 0:
		return fmt.Errorf("runtime: heartbeat available_slots must be >= 0 (got %d)", h.AvailableSlots)
	}
	return nil
}

// validateFenceToken enforces the node-v1 X-Fence-Token minimum (>= 1).
func validateFenceToken(fenceToken int64) error {
	if fenceToken < 1 {
		return fmt.Errorf("runtime: fence token must be >= 1 (got %d)", fenceToken)
	}
	return nil
}

// Attempt mirrors the node Attempt schema returned by claim, renew and
// complete.
type Attempt struct {
	ID                 string  `json:"id"`
	SchemaVersion      string  `json:"schema_version"`
	Revision           int64   `json:"revision"`
	CreatedAt          string  `json:"created_at"`
	UpdatedAt          string  `json:"updated_at"`
	JobID              string  `json:"job_id"`
	SystemID           string  `json:"system_id"`
	FenceToken         int64   `json:"fence_token"`
	LeaseExpiresAtMs   int64   `json:"lease_expires_at_ms"`
	CancelRequested    bool    `json:"cancel_requested,omitempty"`
	HandoffMode        string  `json:"handoff_mode"`
	IsolationClass     string  `json:"isolation_class"`
	EstimatedUnits     int64   `json:"estimated_units"`
	MeasuredUsage      int64   `json:"measured_usage"`
	MeasuredDurationMS *int64  `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool   `json:"log_complete,omitempty"`
	ExecutorDigest     *string `json:"executor_digest,omitempty"`
	State              string  `json:"state"`
}

// AttemptJob is the exact execution identity exposed for a live claimed or
// running attempt. It is input provenance for local derivation, never a
// credential or result.
type AttemptJob struct {
	JobID             string                    `json:"job_id"`
	SourceID          string                    `json:"source_id"`
	ProfileID         string                    `json:"profile_id"`
	TrustTier         string                    `json:"trust_tier"`
	HandoffMode       string                    `json:"handoff_mode"`
	CancelRequested   bool                      `json:"cancel_requested,omitempty"`
	Impact            domain.JobImpact          `json:"impact"`
	ToolchainBindings []domain.ToolchainBinding `json:"toolchain_bindings,omitempty"`
}

// Credentials mirrors the node Credentials schema returned by
// POST /v1/node/attempts/{attId}/credentials.
type Credentials struct {
	SecretRef string    `json:"secret_ref"`
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// PresignRequest is the POST /v1/node/attempts/{attId}/artifacts/presign body.
type PresignRequest struct {
	ArtifactPath string `json:"artifact_path"`
	Method       string `json:"method"`
}

// Presign mirrors the node Presign schema returned by
// POST /v1/node/attempts/{attId}/artifacts/presign.
type Presign struct {
	URL       string    `json:"url"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Completion is the POST /v1/node/attempts/{attId}/complete request body.
type Completion struct {
	ExitCode           int64   `json:"exit_code"`
	CompletionID       string  `json:"completion_id"`
	MeasuredUsage      *int64  `json:"measured_usage,omitempty"`
	MeasuredDurationMS *int64  `json:"measured_duration_ms,omitempty"`
	LogComplete        *bool   `json:"log_complete,omitempty"`
	ExecutorDigest     *string `json:"executor_digest,omitempty"`
	OutcomeClass       *string `json:"outcome_class,omitempty"`
}

type claimRequest struct {
	AttemptID string `json:"attempt_id"`
}

type logBatchRequest struct {
	Offset   int64    `json:"offset"`
	Messages []string `json:"messages"`
}

// Problem mirrors the RFC 9457 problem document returned on errors.
type Problem struct {
	Type     string `json:"type"`
	Title    string `json:"title"`
	Status   int    `json:"status"`
	Detail   string `json:"detail,omitempty"`
	Instance string `json:"instance,omitempty"`
	Code     string `json:"code,omitempty"`
}

// APIError is a non-2xx node-plane response.
type APIError struct {
	Status  int
	Problem Problem
}

func (e *APIError) Error() string {
	if e.Problem.Title != "" {
		return fmt.Sprintf("runtime: node API %d: %s", e.Status, e.Problem.Title)
	}
	return fmt.Sprintf("runtime: node API %d", e.Status)
}

type Ticket struct {
	ExpiresAt time.Time `json:"expires_at"`
	Ticket    string    `json:"ticket"`
}
