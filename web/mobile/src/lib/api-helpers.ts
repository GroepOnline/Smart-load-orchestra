import { DEFAULT_BROWSER_CALLBACK_PATH, OrchestraClientError } from "@groeponline/orchestra-sdk";
import { parseMobileTelemetryConfig } from "./telemetry";
import type { CachedSnapshot, MobileAuthConfig, OnboardingStatus } from "./types";

const TOKEN_STORAGE_KEY = "orchestra_mobile_bearer_token";
const SNAPSHOT_CACHE_KEY = "orchestra_mobile_snapshot_v1";
export const AUTH_CONFIG_PATH = "/app/auth-config.json";

export const DEFAULT_AUTH_CONFIG: MobileAuthConfig = {
  oauth_enabled: false,
  scopes: [],
  redirect_path: DEFAULT_BROWSER_CALLBACK_PATH,
};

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

const OAUTH_ERROR_GUIDANCE: Record<string, string> = {
  invalid_scope:
    "Sign-in rejected (invalid_scope): verify that your identity provider permits the operator scopes for CHEF_MOBILE_UI_CLIENT_ID.",
  unauthorized_client:
    "Sign-in rejected (unauthorized_client): verify that CHEF_MOBILE_UI_CLIENT_ID is registered as a public browser client on your identity provider.",
  redirect_uri_mismatch:
    "Sign-in rejected (redirect_uri_mismatch): register this server's exact /app/auth/callback URL as an allowed redirect URI on your identity provider.",
  access_denied:
    "Sign-in was cancelled or denied (access_denied): confirm your account has operator access and try again.",
};

function describeOAuthError(message: string): string {
  const match = message.match(/authorization server returned\s+([a-z0-9_.-]+)/i);
  const code = match?.[1]?.toLowerCase() ?? "";
  if (code && code in OAUTH_ERROR_GUIDANCE) {
    return OAUTH_ERROR_GUIDANCE[code];
  }
  for (const [knownCode, guidance] of Object.entries(OAUTH_ERROR_GUIDANCE)) {
    if (message.toLowerCase().includes(knownCode)) {
      return guidance;
    }
  }
  if (code) {
    return `Sign-in failed (${code}). Check your identity provider configuration and try again.`;
  }
  return "Sign-in could not be completed. Please try signing in again.";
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
    return describeOAuthError(err.message);
  }
  return err instanceof Error ? err.message : "Network request failed";
}

export function needsOnboarding(status: OnboardingStatus | null | undefined): boolean {
  if (!status) return false;
  return !status.bootstrapped || status.online_system_count === 0 || status.source_count === 0;
}

export function readCachedSnapshot(): CachedSnapshot | null {
  try {
    const raw = globalThis.localStorage?.getItem(SNAPSHOT_CACHE_KEY);
    if (!raw) return null;
    return JSON.parse(raw) as CachedSnapshot;
  } catch {
    return null;
  }
}

export function writeCachedSnapshot(snapshot: CachedSnapshot): void {
  try {
    globalThis.localStorage?.setItem(SNAPSHOT_CACHE_KEY, JSON.stringify(snapshot));
  } catch {
    // Ignore storage quota errors in private mode.
  }
}

export function clearCachedSnapshot(): void {
  try {
    globalThis.localStorage?.removeItem(SNAPSHOT_CACHE_KEY);
  } catch {
    // Ignore restricted storage contexts.
  }
}

export function parseIssuerHost(issuer: string): string {
  if (!issuer) return "";
  try {
    return new URL(issuer).host;
  } catch {
    return issuer;
  }
}

export function makeIdempotencyKey(): string {
  return globalThis.crypto?.randomUUID?.() ?? `mob-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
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
