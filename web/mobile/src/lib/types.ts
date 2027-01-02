import type { OverviewCacheTelemetry, TelemetryOverview, TelemetryStreamEvent } from "@groeponline/orchestra-sdk";

export type { OverviewCacheTelemetry, TelemetryOverview, TelemetryStreamEvent };
export type TelemetryEvent = TelemetryStreamEvent;

export type TabId = "overview" | "runners" | "queue" | "approvals";
export type RunnerFilter = "all" | "online" | "draining" | "paused";
export type JobFilter = "all" | "queued" | "running" | "failed" | "awaiting_approval";
export type StreamMode = "sse" | "ws" | "offline" | "reconnecting";
export type JobInspectorTab = "summary" | "attempts" | "sidecars" | "cache";

export interface SystemResources {
  cpu_millis: number;
  memory_bytes: number;
  disk_bytes?: number;
}

export interface SystemRecord {
  id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  adapter_type_id: string;
  pool_id: string;
  tier: number;
  resources: SystemResources;
  max_concurrency: number;
  status: "pending" | "online" | "rejected" | "paused" | "unhealthy" | "draining" | "decommissioned";
  labels: string[];
  capabilities: string[];
  maintenance_reason?: string | null;
  drain_deadline_at?: string | null;
  drain_force?: boolean | null;
  active_slots?: number;
  cpu_percent?: number;
  last_heartbeat_at?: string;
}

export interface ServiceReadinessCheck {
  tcp_port?: number;
  timeout_sec?: number;
  interval_ms?: number;
}

export interface ServiceResources {
  cpu_millis?: number;
  memory_bytes?: number;
}

export interface ServiceContainerRecord {
  name: string;
  image: string;
  env?: Record<string, string>;
  ports?: number[];
  readiness?: ServiceReadinessCheck | null;
  resources?: ServiceResources | null;
}

export interface ResolvedJobOutputs {
  env?: Record<string, string>;
  needs?: Record<string, string>;
}

export type ResolvedJobOutputsRecord = ResolvedJobOutputs;

export interface AttemptCacheTelemetry {
  hits?: number;
  misses?: number;
  remote_hits?: number;
  remote_misses?: number;
  remote_download_bytes?: number;
  remote_upload_bytes?: number;
  remote_latency_ms?: number;
}

export type AttemptCacheTelemetryRecord = AttemptCacheTelemetry;

export interface AttemptAnnotationRecord {
  level: "notice" | "warning" | "error" | string;
  message: string;
  file?: string;
  line?: number;
  end_line?: number;
  col?: number;
  end_column?: number;
  title?: string;
}

export interface AttemptRecord {
  id: string;
  revision?: number;
  created_at?: string;
  updated_at?: string;
  job_id: string;
  system_id: string;
  state: "offered" | "claimed" | "running" | "reconciling" | "succeeded" | "failed" | "cancelled" | string;
  outcome_class?: string | null;
  handoff_mode?: string;
  isolation_class?: string;
  measured_duration_ms?: number | null;
  measured_usage?: number;
  log_complete?: boolean | null;
  executor_digest?: string;
  cache_telemetry?: AttemptCacheTelemetry | null;
  outputs?: Record<string, string>;
  summary?: string;
  annotations?: AttemptAnnotationRecord[];
}

export interface AttemptLogEntry {
  offset: number;
  message: string;
}

export type LogRecordItem = AttemptLogEntry;

export interface AttemptLogsPage {
  items: AttemptLogEntry[];
  next_cursor?: string;
}
export interface JobRecord {
  id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  tenant_id: string;
  kind?: "workload" | "approval_gate";
  pool_id: string;
  source_id: string;
  profile_id: string;
  priority: number;
  state:
    | "queued"
    | "awaiting_approval"
    | "dispatching"
    | "running"
    | "reconciling"
    | "retry_wait"
    | "succeeded"
    | "failed"
    | "cancelled";
  handoff_mode?: string;
  system_id?: string;
  display_name?: string;
  latest_attempt_id?: string | null;
  attempt_count?: number;
  service_refs?: string[];
  services?: ServiceContainerRecord[];
  outputs?: Record<string, string>;
  resolved_outputs?: ResolvedJobOutputs | null;
}

export interface ApprovalRecord {
  id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  action: "systems:delete" | "budgets:increase" | "deploy:prod" | "dlq:replay" | "job:approval_gate";
  resource_id: string;
  status: "pending" | "approved" | "rejected";
  reviewer?: string;
}

export interface ExclusiveLeaseRecord {
  id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  key: string;
  holder_id: string;
  fence_token: number;
  expires_at: string;
}

export interface OnboardingPoolSummary {
  id: string;
  name: string;
}

export interface OnboardingProfileSummary {
  id: string;
  timeout_sec: number;
  cache_policy: string;
}

export interface OnboardingStatus {
  bootstrapped: boolean;
  config_revision: number;
  etag: string;
  dispatch_mode: string;
  default_pool_id?: string;
  default_profile_id?: string;
  default_source_id?: string;
  pools: OnboardingPoolSummary[];
  profiles: OnboardingProfileSummary[];
  source_count: number;
  system_count: number;
  online_system_count: number;
  rule_count: number;
  readiness_hints: string[];
}

export interface CachedSnapshot {
  updatedAt: string;
  overview: TelemetryOverview | null;
  systems: SystemRecord[];
  jobs: JobRecord[];
  approvals: ApprovalRecord[];
  leases: ExclusiveLeaseRecord[];
  onboardingStatus?: OnboardingStatus | null;
}

export type SheetTarget =
  | { kind: "runner"; id: string }
  | { kind: "job"; id: string }
  | { kind: "approval"; id: string }
  | { kind: "auth" }
  | null;

export interface ToastMessage {
  id: number;
  tone: "info" | "success" | "warning" | "error";
  text: string;
}

export interface MobileTelemetryConfig {
  sentry_dsn?: string;
  posthog_key?: string;
  posthog_host?: string;
  environment?: string;
  release?: string;
}

export interface MobileAuthConfig {
  oauth_enabled: boolean;
  issuer?: string;
  client_id?: string;
  resource?: string;
  scopes: string[];
  redirect_path: string;
  telemetry?: MobileTelemetryConfig;
}

export interface MobileAuthState {
  mode: "oauth" | "manual" | "none";
  isOAuthEnabled: boolean;
  isAuthenticated: boolean;
  issuer: string;
  issuerHost: string;
  isDpopBound: boolean;
  dpopThumbprint: string;
  expiresAtMs: number;
  scope: string;
}

export interface JobDiagnosticsService {
  name: string;
  image: string;
  ports?: number[];
  readiness?: { tcp_port?: number; timeout_sec?: number; interval_ms?: number };
  resources?: { cpu_millis?: number; memory_bytes?: number };
}

export interface JobDiagnosticsOutputInput {
  key: string;
  env?: string;
  needs_job_id?: string;
  required?: boolean;
}

export interface JobDiagnosticsDependency {
  job_id: string;
  allow_failure?: boolean;
  output_inputs?: JobDiagnosticsOutputInput[];
}

export interface JobDiagnosticsResolvedOutputs {
  env?: Record<string, string>;
  needs?: Record<string, string>;
}

export interface JobDiagnosticsCacheTelemetry {
  hits?: number;
  misses?: number;
  remote_hits?: number;
  remote_misses?: number;
  remote_download_bytes?: number;
  remote_upload_bytes?: number;
  remote_latency_ms?: number;
}

export interface JobDiagnosticsAttempt {
  id: string;
  revision: number;
  system_id: string;
  state: string;
  handoff_mode: string;
  isolation_class: string;
  created_at: string;
  updated_at: string;
  measured_usage?: number;
  measured_duration_ms?: number;
  log_complete?: boolean;
  outcome_class?: string;
  cache_telemetry?: JobDiagnosticsCacheTelemetry;
  outputs?: Record<string, string>;
}

export interface JobDiagnosticsLogRecord {
  offset: number;
  message: string;
}

export interface JobDiagnostics {
  job_id: string;
  revision: number;
  state: string;
  pool_id?: string;
  profile_id?: string;
  priority: number;
  created_at: string;
  updated_at: string;
  latest_attempt_id?: string;
  cache_store_id?: string;
  service_refs?: string[];
  services?: JobDiagnosticsService[];
  depends_on?: JobDiagnosticsDependency[];
  outputs?: Record<string, string>;
  resolved_outputs?: JobDiagnosticsResolvedOutputs;
  attempts: JobDiagnosticsAttempt[];
  latest_attempt_logs: JobDiagnosticsLogRecord[];
  log_tail_truncated: boolean;
  outputs_truncated: boolean;
}
