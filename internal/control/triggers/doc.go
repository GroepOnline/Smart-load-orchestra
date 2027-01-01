// Package triggers implements the internal event trigger Valkey Streams
// consumer, configuration validation, dead-letter handling, and Prometheus
// metrics for Plane 1 Control Plane event triggers.
package triggers

// TriggerEvalResult summarizes the outcome of evaluating EventTrigger rules
// against one event.
type TriggerEvalResult struct {
	MatchedTriggers int      `json:"matched_triggers"`
	AdmittedJobIDs  []string `json:"admitted_job_ids,omitempty"`
	SkippedLoop     int      `json:"skipped_loop,omitempty"`
}

// InternalEventEvalOutcome captures the evaluation result for one event in a batch.
type InternalEventEvalOutcome struct {
	EventID string
	Result  TriggerEvalResult
	Err     error
}
