export type TabId = "overview" | "runners" | "queue" | "approvals";
export type RunnerFilter = "all" | "online" | "draining" | "paused";
export type JobFilter = "all" | "queued" | "running" | "failed" | "awaiting_approval";
export type StreamMode = "sse" | "ws" | "offline" | "reconnecting";
export type JobInspectorTab = "summary" | "attempts" | "sidecars" | "cache";

export interface OverviewCacheTelemetry {
  hits: number;
  misses: number;
  remote_hits: number;
  remote_misses: number;
  remote_download_bytes: number;
  remote_upload_bytes: number;
  hit_rate?: number;
}

export interface TelemetryOverview {
  snapshot_cursor: string;
  systems: number;
  queued_jobs: number;
  awaiting_approval_jobs: number;
  cache_telemetry?: OverviewCacheTelemetry;
  active_sidecars?: number;
}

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

export interface ServiceContainerRecord {
  name: string;
  image: string;
  ports?: number[];
  env?: Record<string, string>;
  readiness?: {
    tcp_port?: number;
    timeout_sec?: number;
  };
}

export interface ResolvedJobOutputsRecord {
  env?: Record<string, string>;
  needs?: Record<string, string>;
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
  latest_attempt_id?: string;
  attempt_count?: number;
  service_refs?: string[];
  services?: ServiceContainerRecord[];
  resolved_outputs?: ResolvedJobOutputsRecord;
}

export interface AttemptCacheTelemetryRecord {
  hits?: number;
  misses?: number;
  remote_hits?: number;
  remote_misses?: number;
  remote_download_bytes?: number;
  remote_upload_bytes?: number;
  remote_latency_ms?: number;
}

export interface AttemptRecord {
  id: string;
  revision: number;
  created_at: string;
  updated_at: string;
  job_id: string;
  system_id: string;
  state: "offered" | "claimed" | "running" | "reconciling" | "succeeded" | "failed" | "cancelled";
  handoff_mode?: string;
  isolation_class?: string;
  measured_duration_ms?: number;
  measured_usage?: number;
  log_complete?: boolean;
  executor_digest?: string;
  cache_telemetry?: AttemptCacheTelemetryRecord;
  outputs?: Record<string, string>;
}

export interface LogRecordItem {
  offset: number;
  message: string;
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

export interface TelemetryEvent {
  id?: string;
  type?: string;
  occurred_at?: string;
  data?: Record<string, unknown>;
}

export interface CachedSnapshot {
  updatedAt: string;
  overview: TelemetryOverview | null;
  systems: SystemRecord[];
  jobs: JobRecord[];
  approvals: ApprovalRecord[];
  leases: ExclusiveLeaseRecord[];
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

export interface MobileAuthConfig {
  oauth_enabled: boolean;
  issuer?: string;
  client_id?: string;
  resource?: string;
  scopes: string[];
  redirect_path: string;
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
