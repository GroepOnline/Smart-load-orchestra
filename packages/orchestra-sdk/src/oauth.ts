import {
  type DPoPAlgorithm,
  type DPoPKeyPair,
  importDPoPPrivateKeyPem,
  signDPoPProof,
  signJwtWithKeyPair,
} from "./dpop.js";

const JWT_BEARER_ASSERTION_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer";
const DEFAULT_TOKEN_TIMEOUT_MS = 10000;
const DEFAULT_TOKEN_MAX_BYTES = 1024 * 1024;
const DEFAULT_ASSERTION_TTL_SEC = 60;
const MAX_ASSERTION_TTL_SEC = 300;
const DEFAULT_REFRESH_LEAD_CAP_MS = 30000;

export type OAuthAuthMethod = "private_key_jwt" | "client_credentials";
export type OAuthClientSecretAuthMethod = "client_secret_basic" | "client_secret_post";

export interface OAuthTokenProviderOptions {
  tokenUrl: string;
  clientId: string;
  authMethod?: OAuthAuthMethod;
  clientSecret?: string;
  clientSecretAuthMethod?: OAuthClientSecretAuthMethod;
  privateKey?: DPoPKeyPair;
  privateKeyPem?: string;
  privateKeyAlgorithm?: DPoPAlgorithm;
  keyId?: string;
  audience?: string;
  assertionTtlSec?: number;
  dpopKey?: DPoPKeyPair;
  dpopKeyPem?: string;
  dpopKeyAlgorithm?: DPoPAlgorithm;
  resource?: string;
  scope?: string;
  refreshSkewMs?: number;
  timeoutMs?: number;
  maxBytes?: number;
  userAgent?: string;
  fetchImpl?: typeof globalThis.fetch;
  now?: () => Date;
}

export interface OrchestraOAuthTokenProvider {
  (params?: Record<string, unknown>): Promise<string>;
  invalidate(params?: Record<string, unknown>, rejectedToken?: string): void;
  getTokenType(): string;
  signDPoPProof(
    method: string,
    url: string,
    accessToken: string,
    nonce?: string,
  ): Promise<string | undefined>;
  redact(text: string): string;
}

function redactSecrets(text: string, secrets: readonly (string | undefined)[]): string {
  let out = text;
  for (const secret of secrets) {
    if (secret && secret.length > 0) {
      out = out.split(secret).join("[REDACTED]");
    }
  }
  return out;
}

function formatBasicClientAuth(clientId: string, clientSecret: string): string {
  const encoded = `${encodeURIComponent(clientId)}:${encodeURIComponent(clientSecret)}`;
  return `Basic ${btoa(encoded)}`;
}

function randomJti(): string {
  const bytes = new Uint8Array(16);
  globalThis.crypto.getRandomValues(bytes);
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

interface TokenResponseBody {
  access_token?: string;
  token_type?: string;
  expires_in?: number;
  error?: string;
  error_description?: string;
}

export function createOAuthTokenProvider(
  options: OAuthTokenProviderOptions,
): OrchestraOAuthTokenProvider {
  const tokenUrl = options.tokenUrl?.trim();
  const clientId = options.clientId?.trim();
  if (!tokenUrl) {
    throw new Error("oauth: tokenUrl is required");
  }
  const parsedTokenUrl = new URL(tokenUrl);
  if (
    parsedTokenUrl.username ||
    parsedTokenUrl.password ||
    (parsedTokenUrl.protocol !== "https:" && parsedTokenUrl.protocol !== "http:")
  ) {
    throw new Error("oauth: tokenUrl must be a valid http(s) URL without userinfo");
  }
  if (!clientId) {
    throw new Error("oauth: clientId is required");
  }

  const hasKey = Boolean(options.privateKey || options.privateKeyPem);
  const hasSecret = Boolean(options.clientSecret);
  const authMethod: OAuthAuthMethod =
    options.authMethod ?? (hasKey ? "private_key_jwt" : "client_credentials");
  if (authMethod === "private_key_jwt") {
    if (!hasKey || hasSecret) {
      throw new Error(
        "oauth: private_key_jwt requires privateKey/privateKeyPem without clientSecret",
      );
    }
  } else if (!hasSecret || hasKey) {
    throw new Error("oauth: client_credentials requires clientSecret without privateKey");
  }

  const secretAuthMethod: OAuthClientSecretAuthMethod =
    options.clientSecretAuthMethod ?? "client_secret_basic";
  const assertionTtlSec = options.assertionTtlSec ?? DEFAULT_ASSERTION_TTL_SEC;
  if (assertionTtlSec <= 0 || assertionTtlSec > MAX_ASSERTION_TTL_SEC) {
    throw new Error(`oauth: assertionTtlSec must be between 1 and ${MAX_ASSERTION_TTL_SEC}`);
  }

  const audience = options.audience?.trim() || tokenUrl;
  const timeoutMs = options.timeoutMs ?? DEFAULT_TOKEN_TIMEOUT_MS;
  const maxBytes = options.maxBytes ?? DEFAULT_TOKEN_MAX_BYTES;
  const userAgent = options.userAgent ?? "chefgroep-exec-sdk/0.1.0";
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const nowFn = options.now ?? (() => new Date());

  const staticSecrets: string[] = [];
  if (options.clientSecret) {
    staticSecrets.push(options.clientSecret, encodeURIComponent(options.clientSecret));
    if (secretAuthMethod === "client_secret_basic") {
      const basic = formatBasicClientAuth(clientId, options.clientSecret);
      staticSecrets.push(basic, basic.slice("Basic ".length));
    }
  }
  if (options.privateKeyPem) {
    staticSecrets.push(options.privateKeyPem.trim());
  }
  if (options.dpopKeyPem) {
    staticSecrets.push(options.dpopKeyPem.trim());
  }

  let resolvedAssertionKey: DPoPKeyPair | undefined = options.privateKey;
  let resolvedDPoPKey: DPoPKeyPair | undefined = options.dpopKey;
  let cachedToken: string | undefined;
  let cachedTokenType = "Bearer";
  let refreshAtMs = 0;
  let tokenEndpointNonce: string | undefined;
  let inFlight: Promise<string> | undefined;
  const recentTokens: string[] = [];

  async function ensureKeys(): Promise<void> {
    if (!resolvedAssertionKey && options.privateKeyPem) {
      resolvedAssertionKey = await importDPoPPrivateKeyPem(
        options.privateKeyPem,
        options.privateKeyAlgorithm,
      );
    }
    if (!resolvedDPoPKey && options.dpopKeyPem) {
      resolvedDPoPKey = await importDPoPPrivateKeyPem(options.dpopKeyPem, options.dpopKeyAlgorithm);
    }
  }

  function rememberToken(tok: string): void {
    if (!recentTokens.includes(tok)) {
      if (recentTokens.length >= 4) recentTokens.shift();
      recentTokens.push(tok);
    }
  }

  function redactAll(text: string, ...extra: (string | undefined)[]): string {
    return redactSecrets(text, [...staticSecrets, ...recentTokens, ...extra]);
  }

  async function performExchangeOnce(nonce?: string): Promise<{
    token?: string;
    tokenType?: string;
    expiresInSec?: number;
    nextNonce?: string;
  }> {
    await ensureKeys();
    const form = new URLSearchParams({ grant_type: "client_credentials" });
    if (options.resource?.trim()) form.set("resource", options.resource.trim());
    if (options.scope?.trim()) form.set("scope", options.scope.trim());

    const headers: Record<string, string> = {
      accept: "application/json",
      "content-type": "application/x-www-form-urlencoded",
      "user-agent": userAgent,
    };

    let assertion: string | undefined;
    if (authMethod === "private_key_jwt" && resolvedAssertionKey) {
      const iat = Math.floor(nowFn().getTime() / 1000);
      const jwtHeader: Record<string, unknown> = {
        typ: "JWT",
        alg: resolvedAssertionKey.algorithm,
      };
      if (options.keyId?.trim()) jwtHeader.kid = options.keyId.trim();
      assertion = await signJwtWithKeyPair(resolvedAssertionKey, jwtHeader, {
        iss: clientId,
        sub: clientId,
        aud: audience,
        jti: randomJti(),
        iat,
        exp: iat + assertionTtlSec,
      });
      form.set("client_id", clientId);
      form.set("client_assertion_type", JWT_BEARER_ASSERTION_TYPE);
      form.set("client_assertion", assertion);
    } else if (options.clientSecret) {
      if (secretAuthMethod === "client_secret_post") {
        form.set("client_id", clientId);
        form.set("client_secret", options.clientSecret);
      } else {
        headers.authorization = formatBasicClientAuth(clientId, options.clientSecret);
      }
    }

    let dpopProof: string | undefined;
    if (resolvedDPoPKey) {
      dpopProof = await signDPoPProof({
        keyPair: resolvedDPoPKey,
        method: "POST",
        url: tokenUrl,
        nonce,
        now: nowFn(),
      });
      headers.dpop = dpopProof;
    }

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const res = await fetchImpl(tokenUrl, {
        method: "POST",
        headers,
        body: form.toString(),
        redirect: "error",
        signal: controller.signal,
      });
      const hdrNonce = res.headers.get("dpop-nonce")?.trim();
      if (hdrNonce && resolvedDPoPKey) {
        tokenEndpointNonce = hdrNonce;
      }
      const rawText = await res.text();
      if (new TextEncoder().encode(rawText).byteLength > maxBytes) {
        throw new Error("oauth: token response exceeds configured byte limit");
      }
      let parsed: TokenResponseBody = {};
      try {
        parsed = JSON.parse(rawText) as TokenResponseBody;
      } catch {
        if (!res.ok) {
          throw new Error(`oauth: token endpoint returned HTTP ${res.status}`);
        }
        throw new Error("oauth: malformed token response");
      }
      if (res.status === 400 && parsed.error === "use_dpop_nonce" && hdrNonce && resolvedDPoPKey) {
        return { nextNonce: hdrNonce };
      }
      if (!res.ok) {
        const errCode = parsed.error
          ? ` (${redactAll(parsed.error, assertion, dpopProof, parsed.access_token)})`
          : "";
        throw new Error(`oauth: token endpoint returned HTTP ${res.status}${errCode}`);
      }
      const tok = parsed.access_token?.trim();
      if (!tok || tok.includes("\r") || tok.includes("\n") || tok.includes("\0")) {
        throw new Error("oauth: token response missing valid access_token");
      }
      if (
        typeof parsed.expires_in !== "number" ||
        !Number.isFinite(parsed.expires_in) ||
        parsed.expires_in <= 0
      ) {
        throw new Error("oauth: token response missing positive expires_in");
      }
      return {
        token: tok,
        tokenType: parsed.token_type?.trim() || "Bearer",
        expiresInSec: parsed.expires_in,
      };
    } catch (err) {
      const rawMsg = err instanceof Error ? err.message : "oauth: token request failed";
      throw new Error(redactAll(rawMsg, assertion, dpopProof));
    } finally {
      clearTimeout(timer);
    }
  }

  async function mintToken(): Promise<string> {
    const first = await performExchangeOnce(tokenEndpointNonce);
    let result = first;
    if (first.nextNonce) {
      result = await performExchangeOnce(first.nextNonce);
    }
    if (!result.token || !result.expiresInSec) {
      throw new Error("oauth: token endpoint failed to issue access token");
    }
    cachedToken = result.token;
    cachedTokenType = result.tokenType ?? "Bearer";
    rememberToken(result.token);
    const expiresMs = result.expiresInSec * 1000;
    const leadMs =
      options.refreshSkewMs ?? Math.min(DEFAULT_REFRESH_LEAD_CAP_MS, Math.floor(expiresMs / 5));
    refreshAtMs = nowFn().getTime() + Math.max(0, expiresMs - leadMs);
    return result.token;
  }

  const provider = (async (): Promise<string> => {
    if (cachedToken && nowFn().getTime() < refreshAtMs) {
      return cachedToken;
    }
    if (!inFlight) {
      inFlight = mintToken().finally(() => {
        inFlight = undefined;
      });
    }
    return inFlight;
  }) as OrchestraOAuthTokenProvider;

  provider.invalidate = (_params?: Record<string, unknown>, rejectedToken?: string): void => {
    if (!rejectedToken || cachedToken === rejectedToken) {
      cachedToken = undefined;
      refreshAtMs = 0;
    }
  };

  provider.getTokenType = (): string => cachedTokenType;

  provider.signDPoPProof = async (
    method: string,
    url: string,
    accessToken: string,
    nonce?: string,
  ): Promise<string | undefined> => {
    await ensureKeys();
    if (!resolvedDPoPKey) return undefined;
    return signDPoPProof({
      keyPair: resolvedDPoPKey,
      method,
      url,
      accessToken,
      nonce,
      now: nowFn(),
    });
  };

  provider.redact = (text: string): string => redactAll(text);

  return provider;
}
