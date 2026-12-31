package ilb

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrAdmission marks job rejection at the admission gate, before scoring.
var ErrAdmission = errors.New("admission gate rejected the job")

// ErrDeadSelector marks a selector that matched zero eligible systems.
var ErrDeadSelector = errors.New("dead selector: no eligible online systems")

// AdmissionError is the typed admission-gate failure.
type AdmissionError struct {
	JobID   string
	Reasons []string
}

func (e *AdmissionError) Error() string {
	return fmt.Sprintf("job %s failed admission: %s", e.JobID, strings.Join(e.Reasons, ", "))
}

// Is reports whether the error is an admission rejection.
func (e *AdmissionError) Is(target error) bool { return target == ErrAdmission }

// DeadSelectorError is the typed dead-selector alarm carrying the aggregated
// rejection reasons that emptied the candidate set. TransientSaturation is true
// only when at least one system in the pool satisfies all static requirements
// (online, isolation, handoff, resources, capabilities, toolchains) and was
// rejected solely for transient capacity, PSI pressure, or burst limits.
type DeadSelectorError struct {
	JobID               string
	PoolID              string
	Reasons             map[string]int
	TransientSaturation bool
}

func (e *DeadSelectorError) Error() string {
	keys := make([]string, 0, len(e.Reasons))
	for reason := range e.Reasons {
		keys = append(keys, reason)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, reason := range keys {
		parts = append(parts, fmt.Sprintf("%s(x%d)", reason, e.Reasons[reason]))
	}
	return fmt.Sprintf("dead selector for job %s in pool %s: %s", e.JobID, e.PoolID, strings.Join(parts, ", "))
}

// Is reports whether the error is a dead-selector alarm.
func (e *DeadSelectorError) Is(target error) bool { return target == ErrDeadSelector }

func isTransientSaturationReason(reason string) bool {
	switch reason {
	case "at_capacity", "psi_cpu", "psi_memory", "psi_io", "psi_stale", "burst_limited":
		return true
	default:
		return false
	}
}

func hasTransientSaturationCandidate(evaluated []ScoredCandidate) bool {
	for i := range evaluated {
		reasons := evaluated[i].RejectionReasons
		if len(reasons) == 0 {
			continue
		}
		allTransient := true
		for _, r := range reasons {
			if !isTransientSaturationReason(r) {
				allTransient = false
				break
			}
		}
		if allTransient {
			return true
		}
	}
	return false
}
