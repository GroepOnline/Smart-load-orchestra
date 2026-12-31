package main

type controlPlaneWebhookConfig struct {
	WebhookDeliveryTimeoutMS     int64  `json:"webhook_delivery_timeout_ms"`
	WebhookMaxDeliveryAttempts   int    `json:"webhook_max_delivery_attempts"`
	WebhookRetryInitialBackoffMS int64  `json:"webhook_retry_initial_backoff_ms"`
	WebhookRetryMaxBackoffMS     int64  `json:"webhook_retry_max_backoff_ms"`
	WebhookRetryMaxRetryAfterMS  int64  `json:"webhook_retry_max_retry_after_ms"`
	WebhookSecretBinding         string `json:"webhook_secret_binding"`
}

type controlPlaneTelemetryConfig struct {
	TelemetryWSTicketTTLMS               int64  `json:"telemetry_ws_ticket_ttl_ms"`
	TelemetryWSTicketTenant              string `json:"telemetry_ws_ticket_tenant"`
	TelemetryStreamPollMS                int64  `json:"telemetry_stream_poll_ms"`
	TelemetryMaxFilteredEventScanBatches int    `json:"telemetry_max_filtered_event_scan_batches"`
	TelemetryRingCapacity                int    `json:"telemetry_ring_capacity"`
	TelemetrySubscriberQueueSize         int    `json:"telemetry_subscriber_queue_size"`
	TelemetryPlaneURL                    string `json:"telemetry_plane_url,omitempty"`
	TelemetryPlaneTimeoutMS              int64  `json:"telemetry_plane_timeout_ms,omitempty"`
}

type controlPlaneNodeWSConfig struct {
	NodeWSTicketTTLMS  int64  `json:"node_ws_ticket_ttl_ms"`
	NodeWSTicketTenant string `json:"node_ws_ticket_tenant"`
}

type controlPlaneScheduleConfig struct {
	ScheduleTickIntervalMS   *int64 `json:"schedule_tick_interval_ms"`
	ScheduleTickBatchSize    *int   `json:"schedule_tick_batch_size"`
	ScheduleLeaseTTLMS       *int64 `json:"schedule_lease_ttl_ms"`
	ScheduleBackfillMaxFires *int   `json:"schedule_backfill_max_fires"`
}

type controlPlaneIdempotencyConfig struct {
	IdempotencyInflightTTLMS            int64 `json:"idempotency_inflight_ttl_ms"`
	PullRequestCancellationBarrierTTLMS int64 `json:"pull_request_cancellation_barrier_ttl_ms"`
	JobCancellationMaxAttempts          *int  `json:"job_cancellation_max_attempts"`
	IdempotencyDoneTTLMS                int64 `json:"idempotency_done_ttl_ms"`
}

type controlPlaneJournalConfig struct {
	MutationJournalTTLMS      int64 `json:"mutation_journal_ttl_ms"`
	MutationJournalIntervalMS int64 `json:"mutation_journal_maintenance_interval_ms"`
	MutationJournalBatchSize  int   `json:"mutation_journal_maintenance_batch_size"`
}

type controlPlaneMigrationConfig struct {
	WorkflowConcurrencyMigrationScanBatchSize int   `json:"workflow_concurrency_migration_scan_batch_size"`
	WorkflowConcurrencyMigrationRetryMS       int64 `json:"workflow_concurrency_migration_retry_ms"`
}

type controlPlaneBudgetConfig struct {
	BudgetLedgerMaxEntries     int64 `json:"budget_ledger_max_entries"`
	BudgetLedgerMinRetentionMS int64 `json:"budget_ledger_min_retention_ms"`
}

type controlPlaneDefaultsConfig struct {
	DefaultPageLimit    int    `json:"default_page_limit"`
	MaxPageLimit        int    `json:"max_page_limit"`
	EventShardCount     int    `json:"event_shard_count"`
	DefaultDispatchMode string `json:"default_dispatch_mode"`
	DefaultDedupePolicy string `json:"default_dedupe_policy"`
	SecretMaxBytes      int64  `json:"secret_max_bytes"`
}

type controlPlaneApprovalConfig struct {
	ApprovalRequiredActions   []string `json:"approval_required_actions"`
	ApprovalReviewerScopes    []string `json:"approval_reviewer_scopes"`
	ApprovalDeployKeyPrefixes []string `json:"approval_deploy_key_prefixes"`
	ApprovalConsumeMaxRetries int      `json:"approval_consume_max_retries"`
}
