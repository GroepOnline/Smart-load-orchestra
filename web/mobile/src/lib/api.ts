import {
  createOrchestraClient,
  OrchestraClientError,
  type OrchestraClient,
  type OrchestraCollectionResponse,
} from "@groeponline/orchestra-sdk";
import { formatEtag } from "./format";
import type {
  ApprovalRecord,
  ExclusiveLeaseRecord,
  JobRecord,
  SystemRecord,
  TelemetryOverview,
} from "./types";

const TOKEN_STORAGE_KEY = "orchestra_mobile_bearer_token";

export function loadStoredToken(): string {
  try {
    return globalThis.sessionStorage?.getItem(TOKEN_STORAGE_KEY) ?? "";
  } catch {
    return "";
  }
}

export function saveStoredToken(token: string): void {
  try {
    const trimmed = token.trim();
    if (trimmed) {
      globalThis.sessionStorage?.setItem(TOKEN_STORAGE_KEY, trimmed);
    } else {
      globalThis.sessionStorage?.removeItem(TOKEN_STORAGE_KEY);
    }
  } catch {
    // Ignore restricted storage contexts.
  }
}

export function isConflictError(err: unknown): boolean {
  return err instanceof OrchestraClientError && (err.status === 409 || err.status === 412 || err.status === 428);
}

export function isAuthError(err: unknown): boolean {
  return (
    err instanceof OrchestraClientError &&
    (err.status === 401 || err.status === 403 || err.code === "orchestra_credential_unavailable")
  );
}

export function describeApiError(err: unknown): string {
  if (err instanceof OrchestraClientError) {
    if (err.status === 412 || err.status === 409 || err.status === 428) {
      return `Revision conflict (${err.status}): state changed on server, refreshed latest snapshot.`;
    }
    if (err.status === 401) {
      return "Authentication required (401). Set an operator bearer token.";
    }
    return err.problem?.detail ?? err.message ?? `Request failed (${err.status})`;
  }
  return err instanceof Error ? err.message : "Network request failed";
}

export interface MobileApiClient {
  hasToken(): boolean;
  getToken(): string;
  setToken(token: string): void;
  fetchClusterSnapshot(): Promise<{
    overview: TelemetryOverview;
    systems: SystemRecord[];
    jobs: JobRecord[];
    approvals: ApprovalRecord[];
    leases: ExclusiveLeaseRecord[];
  }>;
  pauseSystem(id: string, reason?: string): Promise<void>;
  resumeSystem(id: string): Promise<void>;
  drainSystem(id: string, reason?: string): Promise<void>;
  cancelJob(id: string): Promise<JobRecord>;
  retryJob(id: string): Promise<JobRecord>;
  approveApproval(id: string, revision: number): Promise<ApprovalRecord>;
  rejectApproval(id: string, revision: number): Promise<ApprovalRecord>;
  renewExclusiveLease(id: string, revision: number, ttlMs: number): Promise<ExclusiveLeaseRecord>;
  releaseExclusiveLease(id: string, revision: number): Promise<void>;
  issueWsTicket(): Promise<{ ticket: string; expires_at: string }>;
}

function makeIdempotencyKey(): string {
  return globalThis.crypto?.randomUUID?.() ?? `mob-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

export function createMobileApiClient(origin = globalThis.location?.origin ?? "http://127.0.0.1:8080"): MobileApiClient {
  let token = loadStoredToken();

  function buildSdk(): OrchestraClient {
    return createOrchestraClient({
      baseUrl: origin,
      allowLoopbackHttp: true,
      userAgent: "chefgroep-exec-mobile-pwa/0.1.0",
      getAccessToken: () => {
        if (!token) {
          throw new OrchestraClientError("orchestra_credential_unavailable", 401, "Missing operator bearer token");
        }
        return token;
      },
    });
  }

  return {
    hasToken: () => token.trim().length > 0,
    getToken: () => token,
    setToken(next: string) {
      token = next.trim();
      saveStoredToken(token);
    },

    async fetchClusterSnapshot() {
      const sdk = buildSdk();
      const [overviewRes, systemsRes, jobsRes, approvalsRes, leasesRes] = await Promise.all([
        sdk.getOverview<TelemetryOverview>(),
        sdk.listSystems(),
        sdk.listJobs(),
        sdk.listApproval<OrchestraCollectionResponse>(),
        sdk.listExclusiveLease<OrchestraCollectionResponse>(),
      ]);
      return {
        overview: overviewRes.data,
        systems: (systemsRes.data.items ?? []) as unknown as SystemRecord[],
        jobs: (jobsRes.data.items ?? []) as unknown as JobRecord[],
        approvals: (approvalsRes.data.items ?? []) as unknown as ApprovalRecord[],
        leases: (leasesRes.data.items ?? []) as unknown as ExclusiveLeaseRecord[],
      };
    },

    async pauseSystem(id: string, reason?: string) {
      const sdk = buildSdk();
      await sdk.pauseSystem(
        { id },
        {
          idempotencyKey: makeIdempotencyKey(),
          body: reason ? { reason } : {},
        },
      );
    },

    async resumeSystem(id: string) {
      const sdk = buildSdk();
      await sdk.resumeSystem({ id }, { idempotencyKey: makeIdempotencyKey() });
    },

    async drainSystem(id: string, reason?: string) {
      const sdk = buildSdk();
      await sdk.drainSystem(
        { id },
        {
          idempotencyKey: makeIdempotencyKey(),
          body: reason ? { reason } : {},
        },
      );
    },

    async cancelJob(id: string) {
      const sdk = buildSdk();
      const res = await sdk.cancelJob<JobRecord>({ id }, { idempotencyKey: makeIdempotencyKey() });
      return res.data;
    },

    async retryJob(id: string) {
      const sdk = buildSdk();
      const res = await sdk.retryJob<JobRecord>({ id }, { idempotencyKey: makeIdempotencyKey(), body: {} });
      return res.data;
    },

    async approveApproval(id: string, revision: number) {
      const sdk = buildSdk();
      const res = await sdk.approveApproval<ApprovalRecord>(
        { id },
        {
          idempotencyKey: makeIdempotencyKey(),
          ifMatch: formatEtag(revision),
        },
      );
      return res.data;
    },

    async rejectApproval(id: string, revision: number) {
      const sdk = buildSdk();
      const res = await sdk.rejectApproval<ApprovalRecord>(
        { id },
        {
          idempotencyKey: makeIdempotencyKey(),
          ifMatch: formatEtag(revision),
        },
      );
      return res.data;
    },

    async renewExclusiveLease(id: string, revision: number, ttlMs: number) {
      const sdk = buildSdk();
      const res = await sdk.renewExclusiveLease<ExclusiveLeaseRecord>(
        { id },
        {
          ifMatch: formatEtag(revision),
          body: { ttl_ms: ttlMs },
        },
      );
      return res.data;
    },

    async releaseExclusiveLease(id: string, revision: number) {
      const sdk = buildSdk();
      await sdk.releaseExclusiveLease({ id }, { ifMatch: formatEtag(revision) });
    },

    async issueWsTicket() {
      const sdk = buildSdk();
      const res = await sdk.issueTelemetryTicket<{ ticket: string; expires_at: string }>({
        idempotencyKey: makeIdempotencyKey(),
      });
      return res.data;
    },
  };
}
