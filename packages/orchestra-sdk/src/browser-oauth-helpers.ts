import { base64UrlEncode, type DPoPKeyPair, signDPoPProof } from "./dpop.js";
import type { DPoPKeyStore } from "./dpop-store.js";
import type { OrchestraOAuthTokenProvider } from "./oauth.js";

export const DEFAULT_BROWSER_CALLBACK_PATH = "/app/auth/callback";

const textEncoder = new TextEncoder();

export interface KeyValueStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export interface PKCEPair {
  readonly codeVerifier: string;
  readonly codeChallenge: string;
  readonly codeChallengeMethod: "S256";
}

export interface BrowserOAuthSession {
  readonly accessToken: string;
  readonly tokenType: string;
  readonly expiresAtMs: number;
  readonly refreshToken?: string;
  readonly scope?: string;
  readonly dpopThumbprint?: string;
}

export interface BuildAuthorizeUrlOptions {
  returnTo?: string;
  extraParams?: Record<string, string>;
}

export interface AuthorizeRequest {
  readonly url: string;
  readonly state: string;
  readonly codeChallenge: string;
  readonly codeChallengeMethod: "S256";
  readonly redirectUri: string;
  readonly dpopJkt: string;
}

export interface BrowserSignOutOptions {
  clearDPoPKey?: boolean;
}

export interface BrowserOAuthTokenProviderOptions {
  issuer?: string;
  authorizeUrl?: string;
  tokenUrl?: string;
  revocationUrl?: string;
  clientId: string;
  redirectUri?: string;
  resource?: string;
  scope?: string;
  dpopKeyStore?: DPoPKeyStore;
  dpopKeyId?: string;
  pkceStorage?: KeyValueStorage;
  pkceStorageKey?: string;
  pkceTtlMs?: number;
  sessionStorage?: KeyValueStorage | null;
  sessionStorageKey?: string;
  navigate?: (url: string) => void;
  refreshSkewMs?: number;
  timeoutMs?: number;
  maxBytes?: number;
  userAgent?: string;
  fetchImpl?: typeof globalThis.fetch;
  now?: () => Date;
}

export interface OrchestraBrowserOAuthTokenProvider extends OrchestraOAuthTokenProvider {
  buildAuthorizeUrl(options?: BuildAuthorizeUrlOptions): Promise<AuthorizeRequest>;
  login(options?: BuildAuthorizeUrlOptions): Promise<AuthorizeRequest>;
  handleCallback(callbackUrl?: string): Promise<BrowserOAuthSession>;
  getSession(): BrowserOAuthSession | undefined;
  isAuthenticated(): boolean;
  signOut(options?: BrowserSignOutOptions): Promise<void>;
  getDPoPThumbprint(): Promise<string>;
}

export interface PendingPKCETransaction {
  state: string;
  codeVerifier: string;
  redirectUri: string;
  createdAtMs: number;
  returnTo?: string;
}

export interface TokenEndpointResponse {
  access_token?: string;
  refresh_token?: string;
  token_type?: string;
  expires_in?: number;
  scope?: string;
  error?: string;
  error_description?: string;
}

function randomBase64Url(byteLength: number): string {
  const bytes = new Uint8Array(byteLength);
  globalThis.crypto.getRandomValues(bytes);
  return base64UrlEncode(bytes);
}

export async function computePKCEChallengeS256(codeVerifier: string): Promise<string> {
  const digest = await globalThis.crypto.subtle.digest("SHA-256", textEncoder.encode(codeVerifier));
  return base64UrlEncode(new Uint8Array(digest));
}

export async function generatePKCEPair(): Promise<PKCEPair> {
  const codeVerifier = randomBase64Url(32);
  const codeChallenge = await computePKCEChallengeS256(codeVerifier);
  return { codeVerifier, codeChallenge, codeChallengeMethod: "S256" };
}

export function generateRandomState(): string {
  return randomBase64Url(16);
}

export function validateHttpUrl(raw: string, label: string, forbidFragment = false): string {
  const trimmed = raw.trim();
  if (!trimmed) {
    throw new Error(`oauth: ${label} is required`);
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new Error(`oauth: ${label} must be a valid http(s) URL`);
  }
  if (
    parsed.username ||
    parsed.password ||
    (parsed.protocol !== "https:" && parsed.protocol !== "http:") ||
    (forbidFragment && parsed.hash)
  ) {
    throw new Error(
      `oauth: ${label} must be a valid http(s) URL without userinfo${forbidFragment ? " or fragment" : ""}`,
    );
  }
  return trimmed;
}

export function resolveDefaultRedirectUri(): string {
  const loc = globalThis.location;
  if (!loc?.origin || loc.origin === "null") {
    throw new Error("oauth: redirectUri is required when window.location.origin is unavailable");
  }
  return `${loc.origin}${DEFAULT_BROWSER_CALLBACK_PATH}`;
}

export function resolveDefaultPkceStorage(): KeyValueStorage {
  if (globalThis.sessionStorage) {
    return globalThis.sessionStorage;
  }
  throw new Error("oauth: pkceStorage is required when sessionStorage is unavailable");
}

export function resolveDefaultSessionStorage(opt: KeyValueStorage | null | undefined): KeyValueStorage | undefined {
  if (opt === null) return undefined;
  if (opt !== undefined) return opt;
  return globalThis.localStorage ?? globalThis.sessionStorage ?? undefined;
}

export function normalizeTokenType(raw?: string): string {
  const trimmed = raw?.trim();
  if (!trimmed) return "DPoP";
  if (trimmed.toLowerCase() === "dpop") return "DPoP";
  return trimmed;
}

export function isSafeToken(value: string | undefined): value is string {
  return Boolean(value && !value.includes("\r") && !value.includes("\n") && !value.includes("\0"));
}

export function redactValues(text: string, secrets: readonly (string | undefined)[]): string {
  let out = text;
  for (const secret of secrets) {
    if (secret && secret.length > 0) {
      out = out.split(secret).join("[REDACTED]");
    }
  }
  return out;
}

export function constantTimeEqual(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i += 1) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}

export interface TokenPostContext {
  tokenUrl: string;
  form: URLSearchParams;
  dpopKey: DPoPKeyPair;
  nonce?: string;
  timeoutMs: number;
  maxBytes: number;
  userAgent?: string;
  fetchImpl: typeof globalThis.fetch;
  nowFn: () => Date;
  onNonce: (nonce: string) => void;
  rememberSecret: (secret?: string) => void;
  redactAll: (text: string, ...extra: (string | undefined)[]) => string;
  extraSecrets: (string | undefined)[];
}

export async function postTokenFormOnce(
  ctx: TokenPostContext,
): Promise<{ response?: TokenEndpointResponse; nextNonce?: string; status?: number }> {
  const headers: Record<string, string> = {
    accept: "application/json",
    "content-type": "application/x-www-form-urlencoded",
  };
  if (ctx.userAgent) headers["user-agent"] = ctx.userAgent;

  const dpopProof = await signDPoPProof({
    keyPair: ctx.dpopKey,
    method: "POST",
    url: ctx.tokenUrl,
    nonce: ctx.nonce,
    now: ctx.nowFn(),
  });
  headers.dpop = dpopProof;
  ctx.rememberSecret(dpopProof);

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), ctx.timeoutMs);
  try {
    const res = await ctx.fetchImpl(ctx.tokenUrl, {
      method: "POST",
      headers,
      body: ctx.form.toString(),
      redirect: "error",
      signal: controller.signal,
    });
    const hdrNonce = res.headers.get("dpop-nonce")?.trim();
    if (hdrNonce) ctx.onNonce(hdrNonce);

    const rawText = await res.text();
    if (textEncoder.encode(rawText).byteLength > ctx.maxBytes) {
      throw new Error("oauth: token response exceeds configured byte limit");
    }
    let parsed: TokenEndpointResponse = {};
    try {
      parsed = JSON.parse(rawText) as TokenEndpointResponse;
    } catch {
      if (!res.ok) throw new Error(`oauth: token endpoint returned HTTP ${res.status}`);
      throw new Error("oauth: malformed token response");
    }
    if (res.status === 400 && parsed.error === "use_dpop_nonce" && hdrNonce) {
      return { nextNonce: hdrNonce };
    }
    return { response: parsed, status: res.status };
  } catch (err) {
    const rawMsg = err instanceof Error ? err.message : "oauth: token request failed";
    throw new Error(ctx.redactAll(rawMsg, dpopProof, ...ctx.extraSecrets));
  } finally {
    clearTimeout(timer);
  }
}

export async function revokeTokenAtEndpoint(params: {
  revocationUrl: string;
  clientId: string;
  token: string;
  hint: "refresh_token" | "access_token";
  timeoutMs: number;
  userAgent?: string;
  fetchImpl: typeof globalThis.fetch;
  redactAll: (text: string, ...extra: (string | undefined)[]) => string;
}): Promise<void> {
  const form = new URLSearchParams({
    token: params.token,
    token_type_hint: params.hint,
    client_id: params.clientId,
  });
  const headers: Record<string, string> = { "content-type": "application/x-www-form-urlencoded" };
  if (params.userAgent) headers["user-agent"] = params.userAgent;

  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), params.timeoutMs);
  try {
    const res = await params.fetchImpl(params.revocationUrl, {
      method: "POST",
      headers,
      body: form.toString(),
      redirect: "error",
      signal: controller.signal,
    });
    await res.body?.cancel().catch(() => undefined);
    if (res.status < 200 || res.status >= 300) {
      throw new Error(`oauth: revoke ${params.hint} returned HTTP ${res.status}`);
    }
  } catch (err) {
    const rawMsg = err instanceof Error ? err.message : `oauth: revoke ${params.hint} failed`;
    throw new Error(params.redactAll(rawMsg, params.token));
  } finally {
    clearTimeout(timer);
  }
}
