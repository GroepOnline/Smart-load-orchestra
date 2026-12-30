// Package replayschema defines the versioned JSONL wire schema shared between
// production telemetry replay export and offline ILB replay simulation.
package replayschema

import "github.com/GroepOnline/Smart-load-orchestra/internal/ilb"

// ReplaySchemaVersion pins the wire format for exported JSONL replay bundles.
const ReplaySchemaVersion = "1.0"

// Replay record kind discriminators.
const (
	ReplayKindSnapshot   = "snapshot"
	ReplayKindPSI        = "psi"
	ReplayKindJobArrival = "job_arrival"
	ReplayKindOutcome    = "outcome"
)

// ReplayPool captures a pool's placement tiers in a replay snapshot.
type ReplayPool struct {
	ID    string         `json:"id"`
	Tiers []ilb.PoolTier `json:"tiers"`
}

// ReplaySystem captures an anonymized system snapshot for replay simulation.
type ReplaySystem struct {
	ID                      string                         `json:"id"`
	PoolID                  string                         `json:"pool_id"`
	Tier                    int                            `json:"tier"`
	Status                  string                         `json:"status"`
	Resources               ilb.Resources                  `json:"resources"`
	MaxConcurrency          int64                          `json:"max_concurrency"`
	InFlight                int64                          `json:"in_flight,omitempty"`
	SupportedIsolation      []string                       `json:"supported_isolation,omitempty"`
	HandoffModes            []string                       `json:"handoff_modes,omitempty"`
	Capabilities            []string                       `json:"capabilities,omitempty"`
	ToolchainCapabilities   []ilb.ToolchainCapabilityInput `json:"toolchain_capabilities,omitempty"`
	BudgetRef               string                         `json:"budget_ref,omitempty"`
	MaxBurstStartsPerMinute int64                          `json:"max_burst_starts_per_minute,omitempty"`
	PSI                     ilb.PSI                        `json:"psi"`
}

// ReplaySnapshot records fleet topology at a point in time.
type ReplaySnapshot struct {
	Pools   []ReplayPool   `json:"pools,omitempty"`
	Systems []ReplaySystem `json:"systems,omitempty"`
}

// ReplayPSIObservation records a pressure-stall reading for one system.
type ReplayPSIObservation struct {
	SystemID    string `json:"system_id"`
	Status      string `json:"status,omitempty"`
	CPUAvg10    int64  `json:"cpu_avg10"`
	MemoryAvg10 int64  `json:"memory_avg10"`
	IOAvg10     int64  `json:"io_avg10"`
	AsOfMs      int64  `json:"as_of_ms"`
}

// ReplayJobArrival records an anonymized job entering the scheduler.
type ReplayJobArrival struct {
	Job  ilb.JobInput  `json:"job"`
	Rule ilb.RuleInput `json:"rule"`
}

// ReplayOutcome records an observed execution outcome used to update learning state.
type ReplayOutcome struct {
	JobID     string `json:"job_id,omitempty"`
	SystemID  string `json:"system_id"`
	LatencyMs int64  `json:"latency_ms"`
	Cost      int64  `json:"cost"`
	Failed    bool   `json:"failed"`
}

// ReplayRecord is one versioned JSONL entry in a production telemetry replay bundle.
type ReplayRecord struct {
	SchemaVersion string                `json:"schema_version"`
	Kind          string                `json:"kind"`
	Sequence      int64                 `json:"sequence"`
	TimestampMs   int64                 `json:"timestamp_ms"`
	Snapshot      *ReplaySnapshot       `json:"snapshot,omitempty"`
	PSI           *ReplayPSIObservation `json:"psi,omitempty"`
	JobArrival    *ReplayJobArrival     `json:"job_arrival,omitempty"`
	Outcome       *ReplayOutcome        `json:"outcome,omitempty"`
}
