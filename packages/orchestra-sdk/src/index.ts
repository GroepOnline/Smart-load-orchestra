import {
  ORCHESTRA_CONTRACT_DIGESTS,
  ORCHESTRA_PATHS,
  type OrchestraCollectionResponse,
  type OrchestraOperationId,
} from "./generated.js";

export {
  ORCHESTRA_CONTRACT_DIGESTS,
  ORCHESTRA_PATHS,
  type OrchestraCollectionResponse,
  type OrchestraOperationId,
};

export const DEFAULT_ORCHESTRA_TIMEOUT_MS = 8000;
export const DEFAULT_ORCHESTRA_MAX_BYTES = 1024 * 1024;
const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;

export type OrchestraErrorCode =
  | "orchestra_invalid_endpoint"
  | "orchestra_credential_unavailable"
  | "orchestra_auth_failed"
  | "orchestra_forbidden"
  | "orchestra_not_found"
  | "orchestra_rate_limited"
  | "orchestra_upstream_error"
  | "orchestra_timeout"
  | "orchestra_response_too_large"
  | "orchestra_empty_response"
  | "orchestra_malformed_response"
  | "orchestra_network_error";

export class OrchestraClientError extends Error {
  readonly code: OrchestraErrorCode;
  readonly status: number;

  constructor(code: OrchestraErrorCode, status: number, message?: string) {
    super(message ?? code);
    this.name = "OrchestraClientError";
    this.code = code;
    this.status = status;
  }
}

export type OrchestraAccessTokenProvider = ((
  params?: Record<string, unknown>,
) => Promise<unknown> | unknown) & {
  invalidate?: (
    params?: Record<string, unknown>,
    rejectedToken?: string,
  ) => Promise<unknown> | unknown;
};

export interface OrchestraClientOptions {
  baseUrl?: string;
  getAccessToken?: OrchestraAccessTokenProvider;
  fetchImpl?: typeof globalThis.fetch;
  timeoutMs?: number;
  maxTimeoutMs?: number;
  maxBytes?: number;
  allowLoopbackHttp?: boolean;
  userAgent?: string;
}

export interface OrchestraRequestOptions {
  timeoutMs?: number;
  headers?: Record<string, string>;
}

export interface OrchestraJsonResult<T = unknown> {
  data: T;
  token: string;
}

export interface OrchestraClient {
  readonly origin: string;
  requestJson<T = unknown>(
    method: string,
    path: string,
    options?: OrchestraRequestOptions & { body?: unknown },
  ): Promise<OrchestraJsonResult<T>>;
  getOverview(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<Record<string, unknown>>>;
  listILBInsights(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listPools(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listSystems(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listJobs(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listAttempts(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listSchedules(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
}

export function redactBearerToken(value: string, token: string): string {
  if (!token || !value) return value;
  return value.split(token).join("[REDACTED]");
}

function isLoopbackHost(hostname: string): boolean {
  const normalized = hostname.replace(/^\[|\]$/g, "").toLowerCase();
  return normalized === "localhost" || normalized === "127.0.0.1" || normalized === "::1";
}

function parseBaseOrigin(baseUrl: unknown, allowLoopbackHttp: boolean): URL {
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

function isValidTimeout(value: unknown, maxTimeoutMs: number): value is number {
  return Number.isInteger(value) && (value as number) >= 1 && (value as number) <= maxTimeoutMs;
}

async function resolveToken(provider: OrchestraAccessTokenProvider): Promise<string> {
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

async function readBoundedBytes(response: Response, maxBytes: number): Promise<string> {
  const contentLength = response.headers.get("content-length");
  if (contentLength !== null) {
    const parsedLength = Number(contentLength);
    if (Number.isFinite(parsedLength) && parsedLength > maxBytes) {
      throw new OrchestraClientError("orchestra_response_too_large", 503);
    }
  }
  if (!response.body) {
    const text = await response.text();
    if (new TextEncoder().encode(text).byteLength > maxBytes) {
      throw new OrchestraClientError("orchestra_response_too_large", 503);
    }
    return text;
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => undefined);
          throw new OrchestraClientError("orchestra_response_too_large", 503);
        }
        chunks.push(value);
      }
    }
  } finally {
    reader.releaseLock();
  }
  const combined = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    combined.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return new TextDecoder().decode(combined);
}

export function createOrchestraClient(options: OrchestraClientOptions = {}): OrchestraClient {
  const {
    baseUrl,
    getAccessToken,
    fetchImpl = globalThis.fetch,
    timeoutMs = DEFAULT_ORCHESTRA_TIMEOUT_MS,
    maxTimeoutMs = 30000,
    maxBytes = DEFAULT_ORCHESTRA_MAX_BYTES,
    allowLoopbackHttp = true,
    userAgent = "chefgroep-exec-sdk/0.1.0",
  } = options;

  const base = parseBaseOrigin(baseUrl, allowLoopbackHttp);
  if (typeof getAccessToken !== "function") {
    throw new OrchestraClientError("orchestra_credential_unavailable", 503);
  }
  if (
    typeof fetchImpl !== "function" ||
    !isValidTimeout(timeoutMs, maxTimeoutMs) ||
    !Number.isInteger(maxBytes) ||
    maxBytes < 1
  ) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }

  async function fetchOnce<T>(params: {
    method: string;
    path: string;
    token: string;
    effectiveTimeout: number;
    reqOptions?: OrchestraRequestOptions & { body?: unknown };
  }): Promise<T> {
    const { method, path, token, effectiveTimeout, reqOptions } = params;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), effectiveTimeout);
    try {
      const headers: Record<string, string> = {
        accept: "application/json",
        authorization: `Bearer ${token}`,
        "user-agent": userAgent,
        ...(reqOptions?.headers ?? {}),
      };
      let serializedBody: string | undefined;
      if (reqOptions?.body !== undefined) {
        headers["content-type"] = "application/json";
        serializedBody = JSON.stringify(reqOptions.body);
      }
      const response = await fetchImpl(`${base.origin}${path}`, {
        method,
        headers,
        body: serializedBody,
        redirect: "error",
        signal: controller.signal,
      });

      if (response.status === 401) {
        throw new OrchestraClientError("orchestra_auth_failed", 503);
      }
      if (response.status === 403) {
        throw new OrchestraClientError("orchestra_forbidden", 503);
      }
      if (response.status === 404) {
        throw new OrchestraClientError("orchestra_not_found", 404);
      }
      if (response.status === 429) {
        throw new OrchestraClientError("orchestra_rate_limited", 503);
      }
      if (!response.ok) {
        throw new OrchestraClientError(
          "orchestra_upstream_error",
          503,
          redactBearerToken(`orchestra_upstream_error (${response.status})`, token),
        );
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
    } catch (error) {
      if (error instanceof OrchestraClientError) throw error;
      if (controller.signal.aborted) {
        throw new OrchestraClientError("orchestra_timeout", 503);
      }
      const msg =
        error instanceof Error ? redactBearerToken(error.message, token) : "orchestra_network_error";
      throw new OrchestraClientError("orchestra_network_error", 503, msg);
    } finally {
      clearTimeout(timer);
    }
  }

  async function requestJson<T = unknown>(
    method: string,
    path: string,
    reqOptions?: OrchestraRequestOptions & { body?: unknown },
  ): Promise<OrchestraJsonResult<T>> {
    const effectiveTimeout = reqOptions?.timeoutMs ?? timeoutMs;
    if (!isValidTimeout(effectiveTimeout, maxTimeoutMs)) {
      throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
    }
    let token = await resolveToken(getAccessToken!);
    try {
      const data = await fetchOnce<T>({ method, path, token, effectiveTimeout, reqOptions });
      return { data, token };
    } catch (error) {
      if (error instanceof OrchestraClientError && error.code === "orchestra_auth_failed") {
        await getAccessToken!.invalidate?.({}, token);
        token = await resolveToken(getAccessToken!);
        const data = await fetchOnce<T>({ method, path, token, effectiveTimeout, reqOptions });
        return { data, token };
      }
      throw error;
    }
  }

  return Object.freeze({
    origin: base.origin,
    requestJson,
    getOverview(reqOptions?: OrchestraRequestOptions) {
      return requestJson<Record<string, unknown>>("GET", ORCHESTRA_PATHS.GetOverview, reqOptions);
    },
    listILBInsights(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>(
        "GET",
        ORCHESTRA_PATHS.ListILBInsights,
        reqOptions,
      );
    },
    listPools(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>("GET", ORCHESTRA_PATHS.ListPool, reqOptions);
    },
    listSystems(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>("GET", ORCHESTRA_PATHS.ListSystem, reqOptions);
    },
    listJobs(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>("GET", ORCHESTRA_PATHS.ListJob, reqOptions);
    },
    listAttempts(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>(
        "GET",
        ORCHESTRA_PATHS.ListAttempts,
        reqOptions,
      );
    },
    listSchedules(reqOptions?: OrchestraRequestOptions) {
      return requestJson<OrchestraCollectionResponse>(
        "GET",
        ORCHESTRA_PATHS.ListSchedule,
        reqOptions,
      );
    },
  });
}
