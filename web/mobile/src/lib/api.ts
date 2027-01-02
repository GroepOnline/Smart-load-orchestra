import {
  type AuthorizeRequest,
  type BrowserOAuthSession,
  createBrowserOAuthTokenProvider,
  createIndexedDBDPoPKeyStore,
  createOrchestraClient,
  DEFAULT_BROWSER_CALLBACK_PATH,
  type DPoPKeyStore,
  formatClientContextHeader,
  type KeyValueStorage,
  type OrchestraBrowserOAuthTokenProvider,
  type OrchestraClient,
  OrchestraClientError,
  type OrchestraCollectionResponse,
} from "@groeponline/orchestra-sdk";
import { getMobileClientContext } from "./client-context";
import { formatEtag } from "./format";
import { parseMobileTelemetryConfig } from "./telemetry";
import type {
  ApprovalRecord,
  ExclusiveLeaseRecord,
  JobRecord,
  MobileAuthConfig,
  MobileAuthState,
  SystemRecord,
  TelemetryOverview,
} from "./types";

const TOKEN_STORAGE_KEY = "orchestra_mobile_bearer_token";
const MOBILE_USER_AGENT = "chefgroep-exec-mobile-pwa/0.1.0";
export const AUTH_CONFIG_PATH = "/app/auth-config.json";

const DEFAULT_AUTH_CONFIG: MobileAuthConfig = {
  oauth_enabled: false,
  scopes: [],
  redirect_path: DEFAULT_BROWSER_CALLBACK_PATH,
};

export interface MobileApiAuthHeaders {
  authorization: string;
  dpopProof?: string;
  token: string;
  tokenType: "DPoP" | "Bearer";
}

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
  if (err instanceof OrchestraClientError) {
    return err.status === 401 || err.status === 403 || err.code === "orchestra_credential_unavailable";
  }
  if (err instanceof Error && err.message.startsWith("oauth:")) {
    return true;
  }
  return false;
}

export function describeApiError(err: unknown): string {
  if (err instanceof OrchestraClientError) {
    if (err.status === 412 || err.status === 409 || err.status === 428) {
      return "State changed on the server; refreshed latest snapshot.";
    }
    if (err.status === 401 || err.code === "orchestra_credential_unavailable") {
      return "Please sign in to connect to this cluster.";
    }
    return err.problem?.detail ?? err.message ?? `Request failed (${err.status})`;
  }
  if (err instanceof Error && err.message.startsWith("oauth:")) {
    return "Sign-in could not be completed. Please try signing in again.";
  }
  return err instanceof Error ? err.message : "Network request failed";
}

function parseIssuerHost(issuer: string): string {
  if (!issuer) return "";
  try {
    return new URL(issuer).host;
  } catch {
    return issuer;
  }
}

export async function fetchMobileAuthConfig(
  origin = globalThis.location?.origin ?? "http://127.0.0.1:8080",
  fetchImpl: typeof globalThis.fetch = globalThis.fetch,
): Promise<MobileAuthConfig> {
  if (typeof fetchImpl !== "function") {
    return { ...DEFAULT_AUTH_CONFIG };
  }
  try {
    const res = await fetchImpl(`${origin}${AUTH_CONFIG_PATH}`, {
      method: "GET",
      cache: "no-store",
      headers: { Accept: "application/json" },
    });
    if (!res.ok) {
      return { ...DEFAULT_AUTH_CONFIG };
    }
    const raw = (await res.json()) as Partial<MobileAuthConfig>;
    return {
      oauth_enabled: Boolean(raw.oauth_enabled && raw.issuer && raw.client_id),
      issuer: typeof raw.issuer === "string" ? raw.issuer.trim() : undefined,
      client_id: typeof raw.client_id === "string" ? raw.client_id.trim() : undefined,
      resource: typeof raw.resource === "string" ? raw.resource.trim() : undefined,
      scopes: Array.isArray(raw.scopes) ? raw.scopes.filter((s): s is string => typeof s === "string") : [],
      redirect_path:
        typeof raw.redirect_path === "string" && raw.redirect_path.startsWith("/")
          ? raw.redirect_path
          : DEFAULT_BROWSER_CALLBACK_PATH,
      telemetry: parseMobileTelemetryConfig(raw.telemetry),
    };
  } catch {
    return { ...DEFAULT_AUTH_CONFIG };
  }
}

export interface MobileApiClient {
  getOrigin(): string;
  getFetchImpl(): typeof globalThis.fetch;
  getClientContextHeader(): string | undefined;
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
  getAuthHeaders(method: string, fullUrl: string, nonce?: string): Promise<MobileApiAuthHeaders | null>;
  invalidateAccessToken(rejectedToken?: string): void;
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
    getFetchImpl: () => fetchImpl,
    getClientContextHeader: () => formatClientContextHeader(getMobileClientContext(authConfig.telemetry?.release)),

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

    async getAuthHeaders(method: string, fullUrl: string, nonce?: string): Promise<MobileApiAuthHeaders | null> {
      if (oauthProvider && isOAuthAuthenticated()) {
        const token = await oauthProvider();
        const tokenType = oauthProvider.getTokenType?.() ?? "DPoP";
        if (tokenType.toLowerCase() === "dpop" && oauthProvider.signDPoPProof) {
          const dpopProof = await oauthProvider.signDPoPProof(method.toUpperCase(), fullUrl, token, nonce);
          return {
            authorization: `DPoP ${token}`,
            dpopProof,
            token,
            tokenType: "DPoP",
          };
        }
        return {
          authorization: `Bearer ${token}`,
          token,
          tokenType: "Bearer",
        };
      }
      const trimmed = manualToken.trim();
      if (!trimmed) {
        return null;
      }
      return {
        authorization: `Bearer ${trimmed}`,
        token: trimmed,
        tokenType: "Bearer",
      };
    },

    invalidateAccessToken(rejectedToken?: string): void {
      oauthProvider?.invalidate?.(undefined, rejectedToken);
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
