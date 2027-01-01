import {
  type DPoPKeyPair,
  normalizeDPoPHTU,
  type OrchestraDPoPConfig,
  parseDPoPNonceChallenge,
  signDPoPProof,
} from "./dpop.js";
import { OrchestraClientError, parseErrorResponse, readBoundedBytes, redactAllValues } from "./errors.js";
import {
  createGeneratedOperations,
  interpolatePath,
  ORCHESTRA_OPERATIONS,
  type OrchestraCollectionResponse,
  type OrchestraGeneratedOperations,
  type OrchestraJsonResult,
  type OrchestraOperationDescriptor,
  type OrchestraOperationId,
  type OrchestraRequestOptions,
  type OrchestraWriteOptions,
} from "./generated.js";
import {
  normalizeMutationMethod,
  type OrchestraMutationMethod,
  type OrchestraMutationOptions,
  resolveMutationIdempotencyKey,
  resolveMutationPath,
} from "./mutate.js";

export {
  type AuthorizeRequest,
  type BrowserOAuthSession,
  type BrowserOAuthTokenProviderOptions,
  type BrowserSignOutOptions,
  type BuildAuthorizeUrlOptions,
  computePKCEChallengeS256,
  createBrowserOAuthTokenProvider,
  DEFAULT_BROWSER_CALLBACK_PATH,
  generatePKCEPair,
  generateRandomState,
  type KeyValueStorage,
  type OrchestraBrowserOAuthTokenProvider,
  type PKCEPair,
} from "./browser-oauth.js";
export {
  computeAccessTokenHash,
  computeJwkThumbprint,
  type DPoPAlgorithm,
  type DPoPKeyPair,
  type GenerateDPoPKeyPairOptions,
  generateDPoPKeyPair,
  generateNonExtractableDPoPKeyPair,
  importDPoPPrivateKeyPem,
  normalizeDPoPHTU,
  type OrchestraDPoPConfig,
  type OrchestraDPoPProofInput,
  parseDPoPNonceChallenge,
  type SignDPoPProofOptions,
  signDPoPProof,
} from "./dpop.js";
export {
  createIndexedDBDPoPKeyStore,
  DEFAULT_DPOP_DB_NAME,
  DEFAULT_DPOP_KEY_ID,
  DEFAULT_DPOP_STORE_NAME,
  type DPoPKeyStore,
  type IndexedDBDPoPKeyStoreOptions,
} from "./dpop-store.js";
export {
  OrchestraClientError,
  type OrchestraClientErrorOptions,
  type OrchestraErrorCode,
  type OrchestraProblemDetails,
  redactBearerToken,
} from "./errors.js";
export {
  CONTROL_OPERATIONS,
  interpolatePath,
  NODE_OPERATIONS,
  ORCHESTRA_CONTRACT_DIGESTS,
  ORCHESTRA_OPERATIONS,
  ORCHESTRA_PATHS,
  type OrchestraCollectionResponse,
  type OrchestraControlOperations,
  type OrchestraGeneratedOperations,
  type OrchestraHttpMethod,
  type OrchestraJsonResult,
  type OrchestraNodeOperations,
  type OrchestraOperationDescriptor,
  type OrchestraOperationId,
  type OrchestraRequestOptions,
  type OrchestraTelemetryOperations,
  type OrchestraWriteOptions,
  TELEMETRY_OPERATIONS,
} from "./generated.js";
export type { OrchestraMutationMethod, OrchestraMutationOptions } from "./mutate.js";
export {
  createOAuthTokenProvider,
  type OAuthAuthMethod,
  type OAuthClientSecretAuthMethod,
  type OAuthTokenProviderOptions,
  type OrchestraOAuthTokenProvider,
} from "./oauth.js";
export * from "./telemetry-ws.js";

export const DEFAULT_ORCHESTRA_TIMEOUT_MS = 8000;
export const DEFAULT_ORCHESTRA_MAX_BYTES = 1024 * 1024;
const TOKEN_PATTERN = /^[\x21-\x7e]{1,8192}$/;

export type OrchestraAccessTokenProvider = ((params?: Record<string, unknown>) => Promise<unknown> | unknown) & {
  invalidate?: (params?: Record<string, unknown>, rejectedToken?: string) => Promise<unknown> | unknown;
  getTokenType?: () => string;
  signDPoPProof?: (method: string, url: string, accessToken: string, nonce?: string) => Promise<string | undefined>;
  redact?: (text: string) => string;
};

export interface OrchestraClientOptions {
  baseUrl?: string;
  getAccessToken?: OrchestraAccessTokenProvider;
  dpopKey?: DPoPKeyPair;
  dpop?: OrchestraDPoPConfig;
  fetchImpl?: typeof globalThis.fetch;
  timeoutMs?: number;
  maxTimeoutMs?: number;
  maxBytes?: number;
  allowLoopbackHttp?: boolean;
  userAgent?: string;
}

export interface OrchestraClient extends OrchestraGeneratedOperations {
  readonly origin: string;
  requestJson<T = unknown>(
    method: string,
    path: string,
    options?: OrchestraWriteOptions,
  ): Promise<OrchestraJsonResult<T>>;
  mutateJson<T = unknown>(
    method: OrchestraMutationMethod,
    path: string,
    options?: OrchestraMutationOptions,
  ): Promise<OrchestraJsonResult<T>>;
  callOperation<T = unknown>(
    operationId: OrchestraOperationId,
    params?: Record<string, string>,
    options?: OrchestraWriteOptions,
  ): Promise<OrchestraJsonResult<T>>;
  listPools(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listSystems(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
  listJobs(options?: OrchestraRequestOptions): Promise<OrchestraJsonResult<OrchestraCollectionResponse>>;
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
  const isAllowedHttp = allowLoopbackHttp && parsed.protocol === "http:" && isLoopbackHost(parsed.hostname);
  if (!isHttps && !isAllowedHttp) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
  }
  return parsed;
}

function isValidTimeout(value: unknown, maxTimeoutMs: number): value is number {
  return Number.isInteger(value) && (value as number) >= 1 && (value as number) <= maxTimeoutMs;
}

function appendQueryParams(path: string, query?: Record<string, string | number | boolean | undefined>): string {
  if (!query) return path;
  const search = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) {
    if (v !== undefined) search.set(k, String(v));
  }
  const qs = search.toString();
  if (!qs) return path;
  return path.includes("?") ? `${path}&${qs}` : `${path}?${qs}`;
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

export function createOrchestraClient(options: OrchestraClientOptions = {}): OrchestraClient {
  const {
    baseUrl,
    getAccessToken,
    dpopKey,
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
  const tokenProvider = getAccessToken;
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

  let resourceDPoPNonce: string | undefined;

  async function buildAuthHeaders(
    method: string,
    fullUrl: string,
    token: string,
    explicitNonce?: string,
  ): Promise<{ authorization: string; dpopProof?: string }> {
    const nonce = explicitNonce ?? resourceDPoPNonce;
    if (dpopKey) {
      const proof = await signDPoPProof({ keyPair: dpopKey, method, url: fullUrl, accessToken: token, nonce });
      return { authorization: `DPoP ${token}`, dpopProof: proof };
    }
    if (dpop) {
      let proof: unknown;
      try {
        proof = await dpop.signProof({
          method: method.toUpperCase(),
          url: normalizeDPoPHTU(fullUrl),
          accessToken: token,
          nonce,
        });
      } catch (error) {
        if (error instanceof OrchestraClientError) throw error;
        const msg =
          error instanceof Error
            ? redactAllValues(error.message, getAccessToken?.redact, token)
            : "orchestra_credential_unavailable";
        throw new OrchestraClientError("orchestra_credential_unavailable", 503, msg);
      }
      if (typeof proof !== "string" || !TOKEN_PATTERN.test(proof)) {
        throw new OrchestraClientError("orchestra_credential_unavailable", 503);
      }
      return { authorization: `DPoP ${token}`, dpopProof: proof };
    }
    const tokenType = tokenProvider.getTokenType?.();
    if (tokenType && tokenType.toLowerCase() === "dpop") {
      if (!tokenProvider.signDPoPProof) {
        throw new OrchestraClientError("orchestra_credential_unavailable", 503);
      }
      let proof: unknown;
      try {
        proof = await tokenProvider.signDPoPProof(method.toUpperCase(), fullUrl, token, nonce);
      } catch (error) {
        if (error instanceof OrchestraClientError) throw error;
        const msg =
          error instanceof Error
            ? redactAllValues(error.message, getAccessToken?.redact, token)
            : "orchestra_credential_unavailable";
        throw new OrchestraClientError("orchestra_credential_unavailable", 503, msg);
      }
      if (typeof proof !== "string" || !TOKEN_PATTERN.test(proof)) {
        throw new OrchestraClientError("orchestra_credential_unavailable", 503);
      }
      return { authorization: `DPoP ${token}`, dpopProof: proof };
    }
    return { authorization: `Bearer ${token}` };
  }

  async function fetchOnce<T>(params: {
    method: string;
    path: string;
    token: string;
    effectiveTimeout: number;
    nonce?: string;
    reqOptions?: OrchestraWriteOptions;
  }): Promise<{ data: T } | { nextNonce: string }> {
    const { method, path, token, effectiveTimeout, nonce, reqOptions } = params;
    const finalPath = appendQueryParams(path, reqOptions?.query);
    const fullUrl = `${base.origin}${finalPath}`;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), effectiveTimeout);
    let dpopProof: string | undefined;
    try {
      const authHeaders = await buildAuthHeaders(method, fullUrl, token, nonce);
      dpopProof = authHeaders.dpopProof;
      const headers: Record<string, string> = {
        accept: "application/json",
        authorization: authHeaders.authorization,
        "user-agent": userAgent,
        ...(reqOptions?.headers ?? {}),
      };
      if (dpopProof) headers.dpop = dpopProof;
      if (reqOptions?.idempotencyKey && !headers["idempotency-key"] && !headers["Idempotency-Key"]) {
        headers["idempotency-key"] = reqOptions.idempotencyKey;
      }
      if (reqOptions?.ifMatch && !headers["if-match"] && !headers["If-Match"]) {
        headers["if-match"] = reqOptions.ifMatch;
      }
      if (reqOptions?.ifNoneMatch && !headers["if-none-match"] && !headers["If-None-Match"]) {
        headers["if-none-match"] = reqOptions.ifNoneMatch;
      }

      let serializedBody: string | undefined;
      if (reqOptions?.body !== undefined) {
        headers["content-type"] = "application/json";
        serializedBody = JSON.stringify(reqOptions.body);
      }

      const response = await fetchImpl(fullUrl, {
        method,
        headers,
        body: serializedBody,
        redirect: "error",
        signal: controller.signal,
      });

      const hdrNonce = response.headers.get("dpop-nonce")?.trim();
      if (hdrNonce && dpopProof) resourceDPoPNonce = hdrNonce;

      if (response.status === 401 && dpopProof) {
        const challengeNonce = parseDPoPNonceChallenge(
          response.headers.get("www-authenticate"),
          response.headers.get("dpop-nonce"),
        );
        if (challengeNonce && !nonce) {
          await response.body?.cancel().catch(() => undefined);
          return { nextNonce: challengeNonce };
        }
      }

      if (!response.ok) {
        throw await parseErrorResponse(response, maxBytes, tokenProvider.redact, token, dpopProof);
      }
      if (response.status === 204) {
        return { data: undefined as T };
      }

      const text = await readBoundedBytes(response, maxBytes);
      if (text.trim().length === 0) {
        throw new OrchestraClientError("orchestra_empty_response", 503);
      }
      try {
        return { data: JSON.parse(text) as T };
      } catch {
        throw new OrchestraClientError("orchestra_malformed_response", 503);
      }
    } catch (error) {
      if (error instanceof OrchestraClientError) throw error;
      if (controller.signal.aborted) {
        throw new OrchestraClientError("orchestra_timeout", 503);
      }
      const msg =
        error instanceof Error
          ? redactAllValues(error.message, getAccessToken?.redact, token, dpopProof)
          : "orchestra_network_error";
      throw new OrchestraClientError("orchestra_network_error", 503, msg);
    } finally {
      clearTimeout(timer);
    }
  }

  async function requestWithNonceRetry<T>(
    method: string,
    path: string,
    token: string,
    effectiveTimeout: number,
    reqOptions?: OrchestraWriteOptions,
  ): Promise<T> {
    const first = await fetchOnce<T>({ method, path, token, effectiveTimeout, reqOptions });
    if ("nextNonce" in first) {
      const retried = await fetchOnce<T>({
        method,
        path,
        token,
        effectiveTimeout,
        nonce: first.nextNonce,
        reqOptions,
      });
      if ("nextNonce" in retried) {
        throw new OrchestraClientError("orchestra_auth_failed", 401, "DPoP nonce challenge repeated");
      }
      return retried.data;
    }
    return first.data;
  }

  async function requestJson<T = unknown>(
    method: string,
    path: string,
    reqOptions?: OrchestraWriteOptions,
  ): Promise<OrchestraJsonResult<T>> {
    const effectiveTimeout = reqOptions?.timeoutMs ?? timeoutMs;
    if (!isValidTimeout(effectiveTimeout, maxTimeoutMs)) {
      throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
    }
    let token = await resolveToken(tokenProvider);
    try {
      const data = await requestWithNonceRetry<T>(method, path, token, effectiveTimeout, reqOptions);
      return { data, token };
    } catch (error) {
      if (error instanceof OrchestraClientError && error.code === "orchestra_auth_failed") {
        await tokenProvider.invalidate?.({}, token);
        token = await resolveToken(tokenProvider);
        const data = await requestWithNonceRetry<T>(method, path, token, effectiveTimeout, reqOptions);
        return { data, token };
      }
      throw error;
    }
  }

  function executeOperation<T = unknown>(
    op: OrchestraOperationDescriptor,
    params?: Record<string, string>,
    reqOptions?: OrchestraWriteOptions,
  ): Promise<OrchestraJsonResult<T>> {
    let resolvedPath: string;
    try {
      resolvedPath = interpolatePath(op.path, params);
    } catch (err) {
      const msg = err instanceof Error ? err.message : "invalid path parameters";
      return Promise.reject(new OrchestraClientError("orchestra_invalid_endpoint", 400, msg));
    }
    return requestJson<T>(op.method, resolvedPath, reqOptions);
  }

  const generatedOps = createGeneratedOperations(executeOperation);

  async function mutateJson<T = unknown>(
    method: OrchestraMutationMethod,
    path: string,
    reqOptions?: OrchestraMutationOptions,
  ): Promise<OrchestraJsonResult<T>> {
    const normalizedMethod = normalizeMutationMethod(method);
    const resolvedPath = resolveMutationPath(path, reqOptions?.pathParams);
    const idemKey = resolveMutationIdempotencyKey(reqOptions?.idempotencyKey, reqOptions?.headers);
    return requestJson<T>(normalizedMethod, resolvedPath, {
      ...reqOptions,
      idempotencyKey: idemKey ?? reqOptions?.idempotencyKey,
    });
  }

  return Object.freeze({
    origin: base.origin,
    requestJson,
    mutateJson,
    callOperation<T = unknown>(
      operationId: OrchestraOperationId,
      params?: Record<string, string>,
      reqOptions?: OrchestraWriteOptions,
    ) {
      return executeOperation<T>(ORCHESTRA_OPERATIONS[operationId], params, reqOptions);
    },
    ...generatedOps,
    listPools(reqOptions?: OrchestraRequestOptions) {
      return generatedOps.listPool(reqOptions);
    },
    listSystems(reqOptions?: OrchestraRequestOptions) {
      return generatedOps.listSystem(reqOptions);
    },
    listJobs(reqOptions?: OrchestraRequestOptions) {
      return generatedOps.listJob(reqOptions);
    },
    listSchedules(reqOptions?: OrchestraRequestOptions) {
      return generatedOps.listSchedule(reqOptions);
    },
  });
}
