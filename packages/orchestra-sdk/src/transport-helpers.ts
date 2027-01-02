import { OrchestraClientError, readBoundedBytes } from "./errors.js";
import type { OrchestraAccessTokenProvider } from "./index.js";

const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;

export function isLoopbackHost(hostname: string): boolean {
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
  const isAllowedHttp = allowLoopbackHttp && parsed.protocol === "http:" && isLoopbackHost(parsed.hostname);
  if (!isHttps && !isAllowedHttp) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  return parsed;
}

export function isValidTimeout(value: unknown, maxTimeoutMs: number): value is number {
  return Number.isInteger(value) && (value as number) >= 1 && (value as number) <= maxTimeoutMs;
}

export function appendQueryParams(path: string, query?: Record<string, string | number | boolean | undefined>): string {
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

export function isValidTokenValue(value: unknown): value is string {
  return typeof value === "string" && TOKEN_PATTERN.test(value);
}

export function hasHeader(headers: Record<string, string>, name: string): boolean {
  const lower = name.toLowerCase();
  return Object.keys(headers).some((key) => key.toLowerCase() === lower);
}

export interface AttemptSignalHandle {
  signal: AbortSignal | undefined;
  isTimedOut: () => boolean;
  cleanup: () => void;
}

export function createAttemptSignal(effectiveTimeout: number | null, callerSignal?: AbortSignal): AttemptSignalHandle {
  if (effectiveTimeout === null) {
    return {
      signal: callerSignal,
      isTimedOut: () => false,
      cleanup: () => {},
    };
  }
  const timeoutController = new AbortController();
  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    timeoutController.abort();
  }, effectiveTimeout);

  if (!callerSignal) {
    return {
      signal: timeoutController.signal,
      isTimedOut: () => timedOut,
      cleanup: () => clearTimeout(timer),
    };
  }

  if (typeof AbortSignal !== "undefined" && typeof AbortSignal.any === "function") {
    return {
      signal: AbortSignal.any([callerSignal, timeoutController.signal]),
      isTimedOut: () => timedOut,
      cleanup: () => clearTimeout(timer),
    };
  }

  const onCallerAbort = () => timeoutController.abort(callerSignal.reason);
  if (callerSignal.aborted) {
    timeoutController.abort(callerSignal.reason);
  } else {
    callerSignal.addEventListener("abort", onCallerAbort, { once: true });
  }
  return {
    signal: timeoutController.signal,
    isTimedOut: () => timedOut,
    cleanup: () => {
      clearTimeout(timer);
      callerSignal.removeEventListener("abort", onCallerAbort);
    },
  };
}

export async function readJsonBody<T>(response: Response, maxBytes: number): Promise<T> {
  if (response.status === 204) {
    return undefined as T;
  }
  const text = await readBoundedBytes(response, maxBytes);
  if (text.trim().length === 0) {
    throw new OrchestraClientError("orchestra_empty_response", 503);
  }
  try {
    return JSON.parse(text) as T;
  } catch {
    throw new OrchestraClientError("orchestra_malformed_response", 503);
  }
}
