import { applyClientTelemetryHeaders, type OrchestraClientContextProvider } from "./client-context.js";
import {
  type DPoPKeyPair,
  normalizeDPoPHTU,
  type OrchestraDPoPConfig,
  parseDPoPNonceChallenge,
  signDPoPProof,
} from "./dpop.js";
import { OrchestraClientError, parseErrorResponse, redactAllValues } from "./errors.js";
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
import {
  appendQueryParams,
  createAttemptSignal,
  hasHeader,
  isValidTimeout,
  isValidTokenValue,
  parseBaseOrigin,
  readJsonBody,
  resolveToken,
} from "./transport-helpers.js";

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
export * from "./client-context.js";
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

export interface OrchestraResponseOptions extends Omit<OrchestraWriteOptions, "timeoutMs"> {
  timeoutMs?: number | null;
  signal?: AbortSignal;
  accept?: string;
}

export interface OrchestraResponseResult {
  response: Response;
  token: string;
}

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
  clientContext?: OrchestraClientContextProvider;
}

export interface OrchestraClient extends OrchestraGeneratedOperations {
  readonly origin: string;
  requestJson<T = unknown>(
    method: string,
    path: string,
    options?: OrchestraWriteOptions,
  ): Promise<OrchestraJsonResult<T>>;
  requestResponse(method: string, path: string, options?: OrchestraResponseOptions): Promise<OrchestraResponseResult>;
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
    clientContext,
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
      if (!isValidTokenValue(proof)) {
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
      if (!isValidTokenValue(proof)) {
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
    effectiveTimeout: number | null;
    defaultAccept?: string;
    nonce?: string;
    reqOptions?: OrchestraResponseOptions;
    parseBody: (response: Response) => Promise<T>;
  }): Promise<{ data: T } | { nextNonce: string }> {
    const { method, path, token, effectiveTimeout, defaultAccept, nonce, reqOptions, parseBody } = params;
    const finalPath = appendQueryParams(path, reqOptions?.query);
    const fullUrl = `${base.origin}${finalPath}`;
    const attemptSignal = createAttemptSignal(effectiveTimeout, reqOptions?.signal);
    let dpopProof: string | undefined;
    try {
      const authHeaders = await buildAuthHeaders(method, fullUrl, token, nonce);
      dpopProof = authHeaders.dpopProof;
      const customHeaders = reqOptions?.headers ?? {};
      const headers: Record<string, string> = {
        authorization: authHeaders.authorization,
        "user-agent": userAgent,
        ...customHeaders,
      };
      if (!hasHeader(customHeaders, "accept")) {
        const acceptValue = reqOptions?.accept ?? defaultAccept;
        if (acceptValue) headers.accept = acceptValue;
      }
      applyClientTelemetryHeaders(headers, clientContext);
      if (dpopProof) headers.dpop = dpopProof;
      if (reqOptions?.idempotencyKey && !hasHeader(headers, "idempotency-key")) {
        headers["idempotency-key"] = reqOptions.idempotencyKey;
      }
      if (reqOptions?.ifMatch && !hasHeader(headers, "if-match")) {
        headers["if-match"] = reqOptions.ifMatch;
      }
      if (reqOptions?.ifNoneMatch && !hasHeader(headers, "if-none-match")) {
        headers["if-none-match"] = reqOptions.ifNoneMatch;
      }

      let serializedBody: string | undefined;
      if (reqOptions?.body !== undefined) {
        if (!hasHeader(headers, "content-type")) {
          headers["content-type"] = "application/json";
        }
        serializedBody = JSON.stringify(reqOptions.body);
      }

      const response = await fetchImpl(fullUrl, {
        method,
        headers,
        body: serializedBody,
        redirect: "error",
        signal: attemptSignal.signal,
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
      return { data: await parseBody(response) };
    } catch (error) {
      if (error instanceof OrchestraClientError) throw error;
      if (attemptSignal.isTimedOut()) {
        throw new OrchestraClientError("orchestra_timeout", 503);
      }
      if (reqOptions?.signal?.aborted) {
        throw error;
      }
      const msg =
        error instanceof Error
          ? redactAllValues(error.message, getAccessToken?.redact, token, dpopProof)
          : "orchestra_network_error";
      throw new OrchestraClientError("orchestra_network_error", 503, msg);
    } finally {
      attemptSignal.cleanup();
    }
  }

  async function requestWithNonceRetry<T>(params: {
    method: string;
    path: string;
    token: string;
    effectiveTimeout: number | null;
    defaultAccept?: string;
    reqOptions?: OrchestraResponseOptions;
    parseBody: (response: Response) => Promise<T>;
  }): Promise<T> {
    const first = await fetchOnce<T>(params);
    if ("nextNonce" in first) {
      const retried = await fetchOnce<T>({ ...params, nonce: first.nextNonce });
      if ("nextNonce" in retried) {
        throw new OrchestraClientError("orchestra_auth_failed", 401, "DPoP nonce challenge repeated");
      }
      return retried.data;
    }
    return first.data;
  }

  async function executeWithAuthRetry<T>(params: {
    method: string;
    path: string;
    effectiveTimeout: number | null;
    defaultAccept?: string;
    reqOptions?: OrchestraResponseOptions;
    parseBody: (response: Response) => Promise<T>;
  }): Promise<{ data: T; token: string }> {
    let token = await resolveToken(tokenProvider);
    try {
      const data = await requestWithNonceRetry<T>({ ...params, token });
      return { data, token };
    } catch (error) {
      if (error instanceof OrchestraClientError && error.code === "orchestra_auth_failed") {
        await tokenProvider.invalidate?.({}, token);
        token = await resolveToken(tokenProvider);
        const data = await requestWithNonceRetry<T>({ ...params, token });
        return { data, token };
      }
      throw error;
    }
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
    return executeWithAuthRetry<T>({
      method,
      path,
      effectiveTimeout,
      defaultAccept: "application/json",
      reqOptions,
      parseBody: (response) => readJsonBody<T>(response, maxBytes),
    });
  }

  async function requestResponse(
    method: string,
    path: string,
    reqOptions?: OrchestraResponseOptions,
  ): Promise<OrchestraResponseResult> {
    const disableTimeout = reqOptions?.timeoutMs === null || reqOptions?.timeoutMs === 0;
    const effectiveTimeout = disableTimeout ? null : (reqOptions?.timeoutMs ?? timeoutMs);
    if (effectiveTimeout !== null && !isValidTimeout(effectiveTimeout, maxTimeoutMs)) {
      throw new OrchestraClientError("orchestra_invalid_endpoint", 503);
    }
    const { data: response, token } = await executeWithAuthRetry<Response>({
      method,
      path,
      effectiveTimeout,
      reqOptions,
      parseBody: (res) => Promise.resolve(res),
    });
    return { response, token };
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
    requestResponse,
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
