import { DEFAULT_BROWSER_CALLBACK_PATH } from "@groeponline/orchestra-sdk";
import { parseMobileTelemetryConfig } from "./telemetry";
import type { MobileAuthConfig } from "./types";

export const AUTH_CONFIG_PATH = "/app/auth-config.json";

export const DEFAULT_AUTH_CONFIG: MobileAuthConfig = {
  oauth_enabled: false,
  scopes: [],
  redirect_path: DEFAULT_BROWSER_CALLBACK_PATH,
};

export function parseIssuerHost(issuer: string): string {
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
