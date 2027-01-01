package serverapp

import (
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
	"github.com/GroepOnline/Smart-load-orchestra/internal/retention"
)

type controlWeights struct {
	Fit      float64 `json:"fit"`
	Load     float64 `json:"load"`
	Pressure float64 `json:"pressure"`
	Latency  float64 `json:"latency"`
	Health   float64 `json:"health"`
	Cost     float64 `json:"cost"`
}

type controlPSILimits struct {
	CPUAvg10MicroPct    int64 `json:"cpu_avg10_micro_pct"`
	MemoryAvg10MicroPct int64 `json:"memory_avg10_micro_pct"`
	IOAvg10MicroPct     int64 `json:"io_avg10_micro_pct"`
	MaxAgeMs            int64 `json:"max_age_ms"`
}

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
	IdempotencyInflightTTLMS  int64 `json:"idempotency_inflight_ttl_ms"`
	IdempotencyDoneTTLMS      int64 `json:"idempotency_done_ttl_ms"`
	MutationJournalTTLMS      int64 `json:"mutation_journal_ttl_ms"`
	MutationJournalIntervalMS int64 `json:"mutation_journal_maintenance_interval_ms"`
	MutationJournalBatchSize  int   `json:"mutation_journal_maintenance_batch_size"`
}

type controlPlaneCancellationConfig struct {
	PullRequestCancellationBarrierTTLMS       int64 `json:"pull_request_cancellation_barrier_ttl_ms"`
	JobCancellationMaxAttempts                *int  `json:"job_cancellation_max_attempts"`
	WorkflowConcurrencyMigrationScanBatchSize int   `json:"workflow_concurrency_migration_scan_batch_size"`
	WorkflowConcurrencyMigrationRetryMS       int64 `json:"workflow_concurrency_migration_retry_ms"`
}

type controlPlaneApprovalConfig struct {
	ApprovalRequiredActions   []string `json:"approval_required_actions"`
	ApprovalReviewerScopes    []string `json:"approval_reviewer_scopes"`
	ApprovalDeployKeyPrefixes []string `json:"approval_deploy_key_prefixes"`
	ApprovalConsumeMaxRetries int      `json:"approval_consume_max_retries"`
}

type controlPlaneDispatchConfig struct {
	DefaultPageLimit           int    `json:"default_page_limit"`
	MaxPageLimit               int    `json:"max_page_limit"`
	EventShardCount            int    `json:"event_shard_count"`
	DefaultDispatchMode        string `json:"default_dispatch_mode"`
	DefaultDedupePolicy        string `json:"default_dedupe_policy"`
	SecretMaxBytes             int64  `json:"secret_max_bytes"`
	BudgetLedgerMaxEntries     int64  `json:"budget_ledger_max_entries"`
	BudgetLedgerMinRetentionMS int64  `json:"budget_ledger_min_retention_ms"`
	NodeReaperBatchSize        int    `json:"node_reaper_batch_size"`
}

type controlPlaneFile struct {
	SchemaVersion int `json:"schema_version"`
	controlPlaneIdempotencyConfig
	controlPlaneCancellationConfig
	controlPlaneScheduleConfig
	controlPlaneDispatchConfig
	controlPlaneNodeWSConfig
	controlPlaneTelemetryConfig
	controlPlaneWebhookConfig
	controlPlaneApprovalConfig
	Scopes authz.ScopePolicy `json:"scopes"`
	WAF    struct {
		MaxBodyBytes      int64 `json:"max_body_bytes"`
		RateLimitRequests int   `json:"rate_limit_requests"`
		RateLimitWindowMS int64 `json:"rate_limit_window_ms"`
		MaxEntries        int   `json:"max_entries"`
	} `json:"waf"`
	Node struct {
		LogBatchMaxMessages     int    `json:"log_batch_max_messages"`
		LogMessageMaxBytes      int64  `json:"log_message_max_bytes"`
		LogMaxStoredLines       int64  `json:"log_max_stored_lines"`
		LogRetentionTTLMS       int64  `json:"log_retention_ttl_ms"`
		CredentialSecretBinding string `json:"credential_secret_binding"`
		CredentialMintTimeoutMS int64  `json:"credential_mint_timeout_ms"`
		StoragePresignTTLSec    int64  `json:"storage_presign_ttl_sec"`
		StorageSTSTimeoutMS     int64  `json:"storage_sts_timeout_ms"`
		StorageTrustedPrefix    string `json:"storage_trusted_prefix"`
		StorageUntrustedPrefix  string `json:"storage_untrusted_prefix"`
	} `json:"node"`
	WaitAOF struct {
		Local     int   `json:"local"`
		Replicas  int   `json:"replicas"`
		TimeoutMS int64 `json:"timeout_ms"`
	} `json:"waitaof"`
	Auth struct {
		Audience                   string   `json:"audience"`
		CompatibilityAudiences     []string `json:"compatibility_audiences"`
		JWTMaxTTLSec               int64    `json:"jwt_max_ttl_sec"`
		IntrospectionTimeoutMS     int64    `json:"introspection_timeout_ms"`
		IntrospectionMaxBodyBytes  int64    `json:"introspection_max_body_bytes"`
		JWKSTimeoutMS              int64    `json:"jwks_timeout_ms"`
		JWKSMaxDocumentBytes       int64    `json:"jwks_max_document_bytes"`
		JWKSMaxKeys                int      `json:"jwks_max_keys"`
		JWKSMinRefreshIntervalMS   int64    `json:"jwks_min_refresh_interval_ms"`
		DPoPClockSkewMS            int64    `json:"dpop_clock_skew_ms"`
		DPoPReplayTTLMS            int64    `json:"dpop_replay_ttl_ms"`
		DPoPReplayMaxEntries       int      `json:"dpop_replay_max_entries"`
		DPoPReplayTimeoutMS        int64    `json:"dpop_replay_timeout_ms"`
		DPoPPublicBaseURL          string   `json:"dpop_public_base_url,omitempty"`
		DPoPTrustProxyHeaders      bool     `json:"dpop_trust_proxy_headers,omitempty"`
		DPoPTrustedProxyCIDRs      []string `json:"dpop_trusted_proxy_cidrs,omitempty"`
		RevocationSyncIntervalMS   int64    `json:"revocation_sync_interval_ms"`
		RevocationStaleThresholdMS int64    `json:"revocation_stale_threshold_ms"`
		RevocationStoreTimeoutMS   int64    `json:"revocation_store_timeout_ms"`
	} `json:"auth"`
	MCP struct {
		CORS mcpadapter.CORSConfig `json:"cors"`
	} `json:"mcp"`
	ILB struct {
		EWMADecay               float64          `json:"ewma_decay"`
		PeakDecay               float64          `json:"peak_decay"`
		UCB1Mu                  float64          `json:"ucb1_mu"`
		DiscountGamma           float64          `json:"discount_gamma"`
		Weights                 controlWeights   `json:"weights"`
		PSILimits               controlPSILimits `json:"psi_limits"`
		MaxErrorStreak          int64            `json:"max_error_streak"`
		ErrorStreakCooldownMS   int64            `json:"error_streak_cooldown_ms"`
		LatencySaturationMS     int64            `json:"latency_saturation_ms"`
		CostSaturationUnits     float64          `json:"cost_saturation_units"`
		FitSaturation           float64          `json:"fit_saturation"`
		TierHysteresis          float64          `json:"tier_hysteresis"`
		TopKPerBudget           int              `json:"top_k_per_budget"`
		MaxBurstStartsPerMinute int64            `json:"max_burst_starts_per_minute"`
		SourceClassCaps         map[string]int64 `json:"source_class_caps"`
		MinEstimatedUnits       int64            `json:"min_estimated_units"`
	} `json:"ilb"`
	EventTriggerStream controlsvc.EventTriggerStreamFileConfig `json:"event_trigger_stream"`
	Retention          retention.PolicyConfig                  `json:"retention"`
}
