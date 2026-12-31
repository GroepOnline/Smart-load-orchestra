import { OrchestraClientError } from "./errors.js";

export const DEFAULT_ORCHESTRA_TIMEOUT_MS = 8000;
export const DEFAULT_ORCHESTRA_MAX_BYTES = 1024 * 1024;
export const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;

export type OrchestraAccessTokenProvider = ((
  params?: Record<string, unknown>,
) => Promise<unknown> | unknown) & {
  invalidate?: (
    params?: Record<string, unknown>,
    rejectedToken?: string,
  ) => Promise<unknown> | unknown;
  getTokenType?: () => string;
  signDPoPProof?: (
    method: string,
    url: string,
    accessToken: string,
    nonce?: string,
  ) => Promise<string | undefined>;
  redact?: (text: string) => string;
};

function isLoopbackHost(hostname: string): boolean {
  const normalized = hostname.replace(/^\[|\]$/g, "").toLowerCase();
  return normalized === "localhost" || normalized === "127.0.0.1" || normalized === "::1";
}

export function parseBaseOrigin(baseUrl: unknown, allowLoopbackHttp: boolean): URL {
  if (typeof baseUrl !== "string" || baseUrl.trim().length === 0) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  let parsed: URL;
  try {
    parsed = new URL(baseUrl);
  } catch {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  if (parsed.pathname !== "/" && parsed.pathname !== "") {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  const isHttps = parsed.protocol === "https:";
  const isAllowedHttp =
    allowLoopbackHttp && parsed.protocol === "http:" && isLoopbackHost(parsed.hostname);
  if (!isHttps && !isAllowedHttp) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  return parsed;
}

export function isValidTimeout(value: unknown, maxTimeoutMs: number): value is number {
  return Number.isInteger(value) && (value as number) >= 1 && (value as number) <= maxTimeoutMs;
}

export function appendQueryParams(
  path: string,
  query?: Record<string, string | number | boolean | undefined>,
): string {
  if (!query) return path;
  const search = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) {
    if (v !== undefined) search.set(k, String(v));
  }
  const qs = search.toString();
  if (!qs) return path;
  return path.includes("?") ? `${path}&${qs}` : `${path}?${qs}`;
}

export async function resolveToken(provider: OrchestraAccessTokenProvider): Promise<string> {
  let token: unknown;
  try {
    token = await provider({});
  } catch (error) {
    if (error instanceof OrchestraClientError) throw error;
    throw new OrchestraClientError("orchestra_credential_unavailable", 503);
  }
  if (typeof token !== "string" || !TOKEN_PATTERN.test(token)) {
    throw new OrchestraClientError("orchestra_credential_unavailable", 503);
  }
  return token;
}
