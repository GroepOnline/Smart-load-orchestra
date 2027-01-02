import {
  type AuthorizeRequest,
  type BrowserOAuthSession,
  createBrowserOAuthTokenProvider,
  createIndexedDBDPoPKeyStore,
  createOrchestraClient,
  DEFAULT_BROWSER_CALLBACK_PATH,
  type DPoPKeyStore,
  type KeyValueStorage,
  type OrchestraBrowserOAuthTokenProvider,
  type OrchestraClient,
  OrchestraClientError,
  type OrchestraCollectionResponse,
} from "@groeponline/orchestra-sdk";
import {
  AUTH_CONFIG_PATH,
  canMutateWorkerLeases,
  DEFAULT_AUTH_CONFIG,
  describeApiError,
  fetchMobileAuthConfig,
  isAuthError,
  isConflictError,
  loadStoredToken,
  makeIdempotencyKey,
  needsOnboarding,
  parseIssuerHost,
  parseOnboardingStatus,
  saveStoredToken,
} from "./api-helpers";
import { getMobileClientContext } from "./client-context";
import { formatEtag } from "./format";
import type {
  ApprovalRecord,
  AttemptLogsPage,
  AttemptRecord,
  ExclusiveLeaseRecord,
  JobDiagnostics,
  JobRecord,
  MobileAuthConfig,
  MobileAuthState,
  OnboardingStatus,
  SystemRecord,
  TelemetryOverview,
} from "./types";

export {
  AUTH_CONFIG_PATH,
  canMutateWorkerLeases,
  describeApiError,
  fetchMobileAuthConfig,
  isAuthError,
  isConflictError,
  loadStoredToken,
  needsOnboarding,
  parseOnboardingStatus,
  saveStoredToken,
};

const MOBILE_USER_AGENT = "chefgroep-exec-mobile-pwa/0.1.0";

export type MobileTelemetrySdkClient = Pick<
  OrchestraClient,
  "origin" | "requestResponse" | "issueTelemetryTicket" | "getOverview" | "listEvents"
>;

export interface MobileApiClientOptions {
  origin?: string;
  fetchImpl?: typeof globalThis.fetch;
  dpopKeyStore?: DPoPKeyStore;
  pkceStorage?: KeyValueStorage;
  sessionStorage?: KeyValueStorage | null;
  navigate?: (url: string) => void;
  now?: () => Date;
  authConfig?: MobileAuthConfig;
}

export interface OnboardingStatusResult {
  status: OnboardingStatus | null;
  error: string | null;
}

export interface ClusterSnapshot {
  overview: TelemetryOverview;
  systems: SystemRecord[];
  jobs: JobRecord[];
  approvals: ApprovalRecord[];
  leases: ExclusiveLeaseRecord[];
  onboardingStatus: OnboardingStatus | null;
  onboardingError: string | null;
}

export interface MobileApiClient {
  getOrigin(): string;
  getTelemetryClient(): MobileTelemetrySdkClient;
  initAuthConfig(): Promise<MobileAuthConfig>;
  getAuthConfig(): MobileAuthConfig;
  getAuthState(): MobileAuthState;
  hasToken(): boolean;
  hasAuth(): boolean;
  getToken(): string;
  setToken(token: string): void;
  login(): Promise<AuthorizeRequest>;
  handleAuthCallback(callbackUrl?: string): Promise<BrowserOAuthSession>;
  signOut(): Promise<void>;
  fetchOverview(): Promise<TelemetryOverview>;
  fetchSystems(): Promise<SystemRecord[]>;
  fetchJobs(): Promise<JobRecord[]>;
  fetchApprovals(): Promise<ApprovalRecord[]>;
  fetchLeases(): Promise<ExclusiveLeaseRecord[]>;
  fetchOnboardingStatus(previous?: OnboardingStatus | null): Promise<OnboardingStatusResult>;
  fetchClusterSnapshot(options?: { previousOnboardingStatus?: OnboardingStatus | null }): Promise<ClusterSnapshot>;
  pauseSystem(id: string, reason?: string): Promise<void>;
  resumeSystem(id: string): Promise<void>;
  drainSystem(id: string, reason?: string): Promise<void>;
  cancelJob(id: string): Promise<JobRecord>;
  retryJob(id: string): Promise<JobRecord>;
  getJobDiagnostics(id: string, logTailLines?: number): Promise<JobDiagnostics>;
  listJobAttempts(jobId: string, cursor?: string): Promise<{ items: AttemptRecord[]; next_cursor?: string }>;
  getAttemptLogs(attId: string, cursor?: string): Promise<AttemptLogsPage>;
  approveApproval(id: string, revision: number): Promise<ApprovalRecord>;
  rejectApproval(id: string, revision: number): Promise<ApprovalRecord>;
  renewExclusiveLease(id: string, revision: number, ttlMs: number): Promise<ExclusiveLeaseRecord>;
  releaseExclusiveLease(id: string, revision: number): Promise<void>;
}

export function createMobileApiClient(
  originOrOptions: string | MobileApiClientOptions = globalThis.location?.origin ?? "http://127.0.0.1:8080",
): MobileApiClient {
  const opts: MobileApiClientOptions =
    typeof originOrOptions === "string" ? { origin: originOrOptions } : originOrOptions;
  const origin = (opts.origin ?? globalThis.location?.origin ?? "http://127.0.0.1:8080").replace(/\/+$/, "");
  const fetchImpl = opts.fetchImpl ?? globalThis.fetch;

  let manualToken = loadStoredToken();
  let authConfig: MobileAuthConfig = opts.authConfig ? { ...opts.authConfig } : { ...DEFAULT_AUTH_CONFIG };
  let oauthProvider: OrchestraBrowserOAuthTokenProvider | null = null;
  let cachedSdk: OrchestraClient | null = null;
  let cachedSdkMode: "oauth" | "manual" | null = null;

  function configureOAuthProvider(cfg: MobileAuthConfig): void {
    authConfig = { ...cfg };
    oauthProvider = null;
    cachedSdk = null;
    cachedSdkMode = null;
    if (!cfg.oauth_enabled || !cfg.issuer || !cfg.client_id) {
      return;
    }
    const redirectPath = cfg.redirect_path || DEFAULT_BROWSER_CALLBACK_PATH;
    const scope = cfg.scopes.length > 0 ? cfg.scopes.join(" ") : undefined;
    oauthProvider = createBrowserOAuthTokenProvider({
      issuer: cfg.issuer,
      clientId: cfg.client_id,
      redirectUri: `${origin}${redirectPath}`,
      resource: cfg.resource || undefined,
      scope,
      dpopKeyStore: opts.dpopKeyStore ?? createIndexedDBDPoPKeyStore(),
      pkceStorage: opts.pkceStorage,
      sessionStorage: opts.sessionStorage,
      navigate: opts.navigate,
      now: opts.now,
      fetchImpl,
      userAgent: MOBILE_USER_AGENT,
    });
  }

  if (opts.authConfig) {
    configureOAuthProvider(opts.authConfig);
  }

  function isOAuthAuthenticated(): boolean {
    return Boolean(oauthProvider?.isAuthenticated());
  }

  function activeMode(): "oauth" | "manual" | "none" {
    if (isOAuthAuthenticated()) return "oauth";
    if (manualToken.trim().length > 0) return "manual";
    return "none";
  }

  function buildSdk(): OrchestraClient {
    const mode = activeMode() === "oauth" ? "oauth" : "manual";
    if (cachedSdk && cachedSdkMode === mode) {
      return cachedSdk;
    }
    const clientContext = () => getMobileClientContext(authConfig.telemetry?.release);
    if (mode === "oauth" && oauthProvider) {
      cachedSdk = createOrchestraClient({
        baseUrl: origin,
        allowLoopbackHttp: true,
        userAgent: MOBILE_USER_AGENT,
        fetchImpl,
        clientContext,
        getAccessToken: oauthProvider,
      });
      cachedSdkMode = "oauth";
      return cachedSdk;
    }
    cachedSdk = createOrchestraClient({
      baseUrl: origin,
      allowLoopbackHttp: true,
      userAgent: MOBILE_USER_AGENT,
      fetchImpl,
      clientContext,
      getAccessToken: () => {
        if (!manualToken.trim()) {
          throw new OrchestraClientError("orchestra_credential_unavailable", 401, "Missing operator credentials");
        }
        return manualToken.trim();
      },
    });
    cachedSdkMode = "manual";
    return cachedSdk;
  }

  return {
    getOrigin: () => origin,
    getTelemetryClient: () => buildSdk(),

    async initAuthConfig(): Promise<MobileAuthConfig> {
      if (opts.authConfig) {
        configureOAuthProvider(opts.authConfig);
        return { ...authConfig };
      }
      const fetched = await fetchMobileAuthConfig(origin, fetchImpl);
      configureOAuthProvider(fetched);
      return { ...authConfig };
    },

    getAuthConfig: () => ({ ...authConfig }),

    getAuthState(): MobileAuthState {
      const mode = activeMode();
      const session = oauthProvider?.getSession();
      const issuer = authConfig.issuer ?? "";
      return {
        mode,
        isOAuthEnabled: Boolean(oauthProvider && authConfig.oauth_enabled),
        isAuthenticated: mode !== "none",
        issuer,
        issuerHost: parseIssuerHost(issuer),
        isDpopBound: mode === "oauth" && Boolean(session?.dpopThumbprint),
        dpopThumbprint: mode === "oauth" ? (session?.dpopThumbprint ?? "") : "",
        expiresAtMs: mode === "oauth" ? (session?.expiresAtMs ?? 0) : 0,
        scope: mode === "oauth" ? (session?.scope ?? "") : "",
      };
    },

    hasAuth: () => activeMode() !== "none",
    hasToken: () => activeMode() !== "none",
    getToken: () => {
      if (isOAuthAuthenticated()) {
        return oauthProvider?.getSession()?.accessToken ?? "";
      }
      return manualToken;
    },
    setToken(next: string) {
      manualToken = next.trim();
      saveStoredToken(manualToken);
      if (cachedSdkMode === "manual") {
        cachedSdk = null;
        cachedSdkMode = null;
      }
    },

    async login(): Promise<AuthorizeRequest> {
      if (!oauthProvider) {
        throw new Error("oauth: sign-in is not configured on this server");
      }
      return oauthProvider.login();
    },

    async handleAuthCallback(callbackUrl?: string): Promise<BrowserOAuthSession> {
      if (!oauthProvider) {
        throw new Error("oauth: sign-in is not configured on this server");
      }
      const session = await oauthProvider.handleCallback(callbackUrl);
      cachedSdk = null;
      cachedSdkMode = null;
      return session;
    },

    async signOut(): Promise<void> {
      manualToken = "";
      saveStoredToken("");
      cachedSdk = null;
      cachedSdkMode = null;
      if (oauthProvider) {
        await oauthProvider.signOut({ clearDPoPKey: true });
      }
    },

    async fetchOverview(): Promise<TelemetryOverview> {
      const res = await buildSdk().getOverview<TelemetryOverview>();
      return res.data;
    },

    async fetchSystems(): Promise<SystemRecord[]> {
      const res = await buildSdk().listSystems();
      return (res.data.items ?? []) as unknown as SystemRecord[];
    },

    async fetchJobs(): Promise<JobRecord[]> {
      const res = await buildSdk().listJobs();
      return (res.data.items ?? []) as unknown as JobRecord[];
    },

    async fetchApprovals(): Promise<ApprovalRecord[]> {
      const res = await buildSdk().listApproval<OrchestraCollectionResponse>();
      return (res.data.items ?? []) as unknown as ApprovalRecord[];
    },

    async fetchLeases(): Promise<ExclusiveLeaseRecord[]> {
      const res = await buildSdk().listExclusiveLease<OrchestraCollectionResponse>();
      return (res.data.items ?? []) as unknown as ExclusiveLeaseRecord[];
    },

    async fetchOnboardingStatus(previous?: OnboardingStatus | null): Promise<OnboardingStatusResult> {
      const sdk = buildSdk();
      const ifNoneMatch = previous?.etag?.trim() ? previous.etag.trim() : undefined;
      try {
        const res = await sdk.getOnboardingStatus<unknown>(ifNoneMatch ? { ifNoneMatch } : undefined);
        const parsed = parseOnboardingStatus(res.data);
        return parsed
          ? { status: parsed, error: null }
          : { status: null, error: "Onboarding status payload was incomplete." };
      } catch (err: unknown) {
        if (err instanceof OrchestraClientError && err.status === 304) {
          return { status: previous ?? null, error: null };
        }
        if (
          (err instanceof OrchestraClientError &&
            (err.status === 401 || err.code === "orchestra_credential_unavailable")) ||
          (err instanceof Error && err.message.startsWith("oauth:"))
        ) {
          throw err;
        }
        if (err instanceof OrchestraClientError && (err.status === 403 || err.status === 404)) {
          return { status: null, error: null };
        }
        return { status: null, error: describeApiError(err) };
      }
    },

    async fetchClusterSnapshot(options?: { previousOnboardingStatus?: OnboardingStatus | null }) {
      const [overview, systems, jobs, approvals, leases, onboarding] = await Promise.all([
        this.fetchOverview(),
        this.fetchSystems(),
        this.fetchJobs(),
        this.fetchApprovals(),
        this.fetchLeases(),
        this.fetchOnboardingStatus(options?.previousOnboardingStatus),
      ]);
      return {
        overview,
        systems,
        jobs,
        approvals,
        leases,
        onboardingStatus: onboarding.status,
        onboardingError: onboarding.error,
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

    async getJobDiagnostics(id: string, logTailLines?: number) {
      const sdk = buildSdk();
      const query = logTailLines !== undefined ? { log_tail_lines: logTailLines } : undefined;
      const res = await sdk.getJobDiagnostics<JobDiagnostics>({ job_id: id }, query ? { query } : undefined);
      return res.data;
    },

    async listJobAttempts(jobId: string, cursor?: string) {
      const sdk = buildSdk();
      const res = await sdk.listJobAttempts<OrchestraCollectionResponse<AttemptRecord>>(
        { job_id: jobId },
        cursor ? { query: { cursor } } : undefined,
      );
      return {
        items: (res.data.items ?? []) as AttemptRecord[],
        next_cursor: typeof res.data.next_cursor === "string" ? res.data.next_cursor : undefined,
      };
    },

    async getAttemptLogs(attId: string, cursor?: string) {
      const sdk = buildSdk();
      const res = await sdk.getAttemptLogs<AttemptLogsPage>({ attId }, cursor ? { query: { cursor } } : undefined);
      return {
        items: Array.isArray(res.data.items) ? res.data.items : [],
        next_cursor: typeof res.data.next_cursor === "string" ? res.data.next_cursor : undefined,
      };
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
  };
}
