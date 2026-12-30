import {
  ORCHESTRA_CONTRACT_DIGESTS,
  ORCHESTRA_PATHS,
  type OrchestraCollectionResponse,
  type OrchestraOperationId,
} from "./generated.js";
import {
  extractDPoPNonceChallenge,
  normalizeDPoPHtu,
  type OrchestraDPoPConfig,
  type OrchestraDPoPProofInput,
} from "./dpop.js";
import {
  buildHttpStatusError,
  OrchestraClientError,
  redactBearerToken,
  redactSecrets,
  type OrchestraClientErrorOptions,
  type OrchestraErrorCode,
  type OrchestraProblemDetails,
} from "./errors.js";

export {
  ORCHESTRA_CONTRACT_DIGESTS,
  ORCHESTRA_PATHS,
  OrchestraClientError,
  redactBearerToken,
  type OrchestraClientErrorOptions,
  type OrchestraCollectionResponse,
  type OrchestraDPoPConfig,
  type OrchestraDPoPProofInput,
  type OrchestraErrorCode,
  type OrchestraOperationId,
  type OrchestraProblemDetails,
};

export const DEFAULT_ORCHESTRA_TIMEOUT_MS = 8000;
export const DEFAULT_ORCHESTRA_MAX_BYTES = 1024 * 1024;
const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;
const MUTATION_METHODS = new Set<OrchestraMutationMethod>(["POST", "PUT", "DELETE", "PATCH"]);
const TEMPLATE_PARAM_PATTERN = /\{([^}]+)\}/g;

export type OrchestraMutationMethod = "POST" | "PUT" | "DELETE" | "PATCH";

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
  dpop?: OrchestraDPoPConfig;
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

export interface OrchestraMutationOptions extends OrchestraRequestOptions {
  body?: unknown;
  idempotencyKey?: string;
  pathParams?: Record<string, string>;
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
  mutateJson<T = unknown>(
    method: OrchestraMutationMethod,
    path: string,
    options?: OrchestraMutationOptions,
  ): Promise<OrchestraJsonResult<T>>;
  getOverview(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<Record<string, unknown>>>;
  listILBInsights(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listPools(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listSystems(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listJobs(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listAttempts(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listSchedules(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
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

function resolveMutationPath(path: string, pathParams?: Record<string, string>): string {
  if (typeof path !== "string" || !path.startsWith("/") || path.includes("://")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid request path");
  }
  if (/[\s\x00-\x1f\x7f]/.test(path)) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid request path");
  }
  const resolved = path.replace(TEMPLATE_PARAM_PATTERN, (_match, rawName: string) => {
    const value = pathParams?.[rawName];
    if (typeof value !== "string" || value.trim().length === 0) {
      throw new OrchestraClientError(
        "orchestra_invalid_endpoint",
        400,
        `unresolved path template parameter "{${rawName}}"`,
      );
    }
    return encodeURIComponent(value);
  });
  if (resolved.includes("{") || resolved.includes("}")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "malformed path template");
  }
  const segments = resolved.split("?")[0]?.split("/") ?? [];
  if (segments.some((seg) => seg === "..")) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "path traversal not allowed");
  }
  return resolved;
}

function hasHeaderCaseInsensitive(headers: Record<string, string> | undefined, target: string): boolean {
  if (!headers) return false;
  const lower = target.toLowerCase();
  return Object.keys(headers).some((key) => key.toLowerCase() === lower);
}

function resolveIdempotencyKey(
  explicitKey: string | undefined,
  headers: Record<string, string> | undefined,
): string | undefined {
  if (explicitKey !== undefined) {
    if (typeof explicitKey !== "string" || !TOKEN_PATTERN.test(explicitKey)) {
      throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "invalid Idempotency-Key");
    }
    return explicitKey;
  }
  if (hasHeaderCaseInsensitive(headers, "idempotency-key")) {
    return undefined;
  }
  return globalThis.crypto.randomUUID();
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

async function resolveDPoPProof(
  dpop: OrchestraDPoPConfig,
  input: OrchestraDPoPProofInput,
): Promise<string> {
  let proof: unknown;
  try {
    proof = await dpop.signProof(input);
  } catch (error) {
    if (error instanceof OrchestraClientError) throw error;
    const msg =
      error instanceof Error
        ? redactSecrets(error.message, [input.accessToken])
        : "orchestra_credential_unavailable";
    throw new OrchestraClientError("orchestra_credential_unavailable", 503, msg);
  }
  if (typeof proof !== "string" || !TOKEN_PATTERN.test(proof)) {
    throw new OrchestraClientError("orchestra_credential_unavailable", 503);
  }
  return proof;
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

async function readErrorBodySafe(response: Response, maxBytes: number): Promise<string> {
  try {
    return await readBoundedBytes(response, maxBytes);
  } catch {
    return "";
  }
}

export function createOrchestraClient(options: OrchestraClientOptions = {}): OrchestraClient {
  const {
    baseUrl,
    getAccessToken,
    dpop,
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
  if (dpop !== undefined && typeof dpop.signProof !== "function") {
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

  let cachedDPoPNonce: string | undefined;

  async function fetchOnce<T>(params: {
    method: string;
    path: string;
    token: string;
    effectiveTimeout: number;
    nonce?: string;
    reqOptions?: OrchestraRequestOptions & { body?: unknown };
  }): Promise<T> {
    const { method, path, token, effectiveTimeout, nonce, reqOptions } = params;
    const requestUrl = `${base.origin}${path}`;
    let dpopProof: string | undefined;
    if (dpop) {
      dpopProof = await resolveDPoPProof(dpop, {
        method: method.toUpperCase(),
        url: normalizeDPoPHtu(requestUrl),
        accessToken: token,
        nonce: nonce ?? cachedDPoPNonce,
      });
    }
    const secrets = [token, dpopProof];
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), effectiveTimeout);
    try {
      const headers: Record<string, string> = {
        accept: "application/json",
        "user-agent": userAgent,
        ...(reqOptions?.headers ?? {}),
        authorization: dpopProof ? `DPoP ${token}` : `Bearer ${token}`,
      };
      if (dpopProof) {
        headers.dpop = dpopProof;
      }
      let serializedBody: string | undefined;
      if (reqOptions?.body !== undefined) {
        headers["content-type"] = "application/json";
        serializedBody = JSON.stringify(reqOptions.body);
      }
      const response = await fetchImpl(requestUrl, {
        method,
        headers,
        body: serializedBody,
        redirect: "error",
        signal: controller.signal,
      });

      const responseNonce = response.headers.get("dpop-nonce")?.trim();
      if (dpop && responseNonce) {
        cachedDPoPNonce = responseNonce;
      }

      if (!response.ok) {
        const rawBody = await readErrorBodySafe(response, maxBytes);
        throw buildHttpStatusError(response, rawBody, secrets);
      }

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
    } catch (error) {
      if (error instanceof OrchestraClientError) throw error;
      if (controller.signal.aborted) {
        throw new OrchestraClientError("orchestra_timeout", 503);
      }
      const msg =
        error instanceof Error ? redactSecrets(error.message, secrets) : "orchestra_network_error";
      throw new OrchestraClientError("orchestra_network_error", 503, msg);
    } finally {
      clearTimeout(timer);
    }
  }

  async function executeWithDPoPNonceRetry<T>(params: {
    method: string;
    path: string;
    token: string;
    effectiveTimeout: number;
    reqOptions?: OrchestraRequestOptions & { body?: unknown };
  }): Promise<{ data: T } | { error: OrchestraClientError; retriedNonce: boolean }> {
    try {
      const data = await fetchOnce<T>(params);
      return { data };
    } catch (error) {
      if (!(error instanceof OrchestraClientError)) {
        throw error;
      }
      if (dpop && error.status === 401) {
        const nextNonce = extractDPoPNonceChallenge(error.wwwAuthenticate, error.dpopNonce);
        if (nextNonce) {
          cachedDPoPNonce = nextNonce;
          try {
            const data = await fetchOnce<T>({ ...params, nonce: nextNonce });
            return { data };
          } catch (retryErr) {
            if (retryErr instanceof OrchestraClientError) {
              return { error: retryErr, retriedNonce: true };
            }
            throw retryErr;
          }
        }
      }
      return { error, retriedNonce: false };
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
    const first = await executeWithDPoPNonceRetry<T>({
      method,
      path,
      token,
      effectiveTimeout,
      reqOptions,
    });
    if ("data" in first) {
      return { data: first.data, token };
    }
    const err = first.error;
    if (err.code === "orchestra_auth_failed") {
      const stillNonce =
        first.retriedNonce &&
        extractDPoPNonceChallenge(err.wwwAuthenticate, err.dpopNonce) !== undefined;
      if (!stillNonce) {
        await getAccessToken!.invalidate?.({}, token);
        token = await resolveToken(getAccessToken!);
        const data = await fetchOnce<T>({ method, path, token, effectiveTimeout, reqOptions });
        return { data, token };
      }
    }
    throw err;
  }

  async function mutateJson<T = unknown>(
    method: OrchestraMutationMethod,
    path: string,
    reqOptions?: OrchestraMutationOptions,
  ): Promise<OrchestraJsonResult<T>> {
    const normalizedMethod = String(method).toUpperCase() as OrchestraMutationMethod;
    if (!MUTATION_METHODS.has(normalizedMethod)) {
      throw new OrchestraClientError(
        "orchestra_invalid_endpoint",
        400,
        `unsupported mutation method "${String(method)}"`,
      );
    }
    const resolvedPath = resolveMutationPath(path, reqOptions?.pathParams);
    const idempotencyKey = resolveIdempotencyKey(reqOptions?.idempotencyKey, reqOptions?.headers);
    const headers: Record<string, string> = { ...(reqOptions?.headers ?? {}) };
    if (idempotencyKey !== undefined) {
      headers["Idempotency-Key"] = idempotencyKey;
    }
    return requestJson<T>(normalizedMethod, resolvedPath, {
      timeoutMs: reqOptions?.timeoutMs,
      body: reqOptions?.body,
      headers,
    });
  }

  return Object.freeze({
    origin: base.origin,
    requestJson,
    mutateJson,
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
