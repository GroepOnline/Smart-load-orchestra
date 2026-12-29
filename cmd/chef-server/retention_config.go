package main

import (
	"fmt"
	"time"
)

type controlRetentionFile struct {
	SweeperIntervalMS           int64 `json:"sweeper_interval_ms"`
	SweeperBatchSize            int   `json:"sweeper_batch_size"`
	EventMaxAgeMS               int64 `json:"event_max_age_ms"`
	EventMaxEntries             int64 `json:"event_max_entries"`
	DecisionTraceMaxAgeMS       int64 `json:"decision_trace_max_age_ms"`
	DecisionTraceMaxEntries     int64 `json:"decision_trace_max_entries"`
	DecisionTraceMinRetentionMS int64 `json:"decision_trace_min_retention_ms"`
	WebhookDLQMaxAgeMS          int64 `json:"webhook_dlq_max_age_ms"`
	WebhookDLQMaxEntries        int64 `json:"webhook_dlq_max_entries"`
}

type retentionRuntimeConfig struct {
	SweeperInterval           time.Duration
	SweeperBatchSize          int
	EventMaxAge               time.Duration
	EventMaxEntries           int64
	DecisionTraceMaxAge       time.Duration
	DecisionTraceMaxEntries   int64
	DecisionTraceMinRetention time.Duration
	WebhookDLQMaxAge          time.Duration
	WebhookDLQMaxEntries      int64
}

func validateControlPlaneRetention(cfg controlPlaneFile) error {
	r := cfg.Retention
	for _, field := range []struct {
		name  string
		value int64
		max   int64
	}{
		{"retention.sweeper_interval_ms", r.SweeperIntervalMS, maxDurationMillis},
		{"retention.event_max_age_ms", r.EventMaxAgeMS, maxDurationMillis},
		{"retention.decision_trace_max_age_ms", r.DecisionTraceMaxAgeMS, maxDurationMillis},
		{"retention.decision_trace_min_retention_ms", r.DecisionTraceMinRetentionMS, maxDurationMillis},
		{"retention.webhook_dlq_max_age_ms", r.WebhookDLQMaxAgeMS, maxDurationMillis},
	} {
		if field.value < 1 {
			return fmt.Errorf("control plane config %s must be positive", field.name)
		}
		if field.value > field.max {
			return fmt.Errorf("control plane config %s exceeds maximum duration", field.name)
		}
	}
	if r.SweeperBatchSize < 1 {
		return fmt.Errorf("control plane config retention.sweeper_batch_size must be positive")
	}
	if r.EventMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.event_max_entries must be positive")
	}
	if r.DecisionTraceMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.decision_trace_max_entries must be positive")
	}
	if r.WebhookDLQMaxEntries < 1 {
		return fmt.Errorf("control plane config retention.webhook_dlq_max_entries must be positive")
	}
	if r.DecisionTraceMinRetentionMS > r.DecisionTraceMaxAgeMS {
		return fmt.Errorf("control plane config retention.decision_trace_min_retention_ms (%d) must be <= retention.decision_trace_max_age_ms (%d)",
			r.DecisionTraceMinRetentionMS, r.DecisionTraceMaxAgeMS)
	}
	return nil
}

func retentionConfigFromFile(cfg controlPlaneFile) retentionRuntimeConfig {
	r := cfg.Retention
	return retentionRuntimeConfig{
		SweeperInterval:           time.Duration(r.SweeperIntervalMS) * time.Millisecond,
		SweeperBatchSize:          r.SweeperBatchSize,
		EventMaxAge:               time.Duration(r.EventMaxAgeMS) * time.Millisecond,
		EventMaxEntries:           r.EventMaxEntries,
		DecisionTraceMaxAge:       time.Duration(r.DecisionTraceMaxAgeMS) * time.Millisecond,
		DecisionTraceMaxEntries:   r.DecisionTraceMaxEntries,
		DecisionTraceMinRetention: time.Duration(r.DecisionTraceMinRetentionMS) * time.Millisecond,
		WebhookDLQMaxAge:          time.Duration(r.WebhookDLQMaxAgeMS) * time.Millisecond,
		WebhookDLQMaxEntries:      r.WebhookDLQMaxEntries,
	}
}

func loadValidatedControlPlaneFile(path string, contract offlineContract) (controlPlaneFile, error) {
	cfg, err := loadControlPlaneFile(path)
	if err != nil {
		return controlPlaneFile{}, err
	}
	if err := validateRetentionAgainstContract(cfg, contract); err != nil {
		return controlPlaneFile{}, err
	}
	return cfg, nil
}
