import {
  type AuthorizeRequest,
  type BrowserOAuthSession,
  type BrowserOAuthTokenProviderOptions,
  type BrowserSignOutOptions,
  type BuildAuthorizeUrlOptions,
  computePKCEChallengeS256,
  constantTimeEqual,
  DEFAULT_BROWSER_CALLBACK_PATH,
  generatePKCEPair,
  generateRandomState,
  isSafeToken,
  type KeyValueStorage,
  normalizeTokenType,
  type OrchestraBrowserOAuthTokenProvider,
  type PendingPKCETransaction,
  type PKCEPair,
  postTokenFormOnce,
  redactValues,
  resolveDefaultPkceStorage,
  resolveDefaultRedirectUri,
  resolveDefaultSessionStorage,
  revokeTokenAtEndpoint,
  validateHttpUrl,
} from "./browser-oauth-helpers.js";
import { computeJwkThumbprint, type DPoPKeyPair, signDPoPProof } from "./dpop.js";
import { createIndexedDBDPoPKeyStore } from "./dpop-store.js";

export {
  type AuthorizeRequest,
  type BrowserOAuthSession,
  type BrowserOAuthTokenProviderOptions,
  type BrowserSignOutOptions,
  type BuildAuthorizeUrlOptions,
  computePKCEChallengeS256,
  DEFAULT_BROWSER_CALLBACK_PATH,
  generatePKCEPair,
  generateRandomState,
  type KeyValueStorage,
  type OrchestraBrowserOAuthTokenProvider,
  type PKCEPair,
};

const DEFAULT_TOKEN_TIMEOUT_MS = 10000;
const DEFAULT_TOKEN_MAX_BYTES = 1024 * 1024;
const DEFAULT_REFRESH_LEAD_CAP_MS = 30000;
const DEFAULT_PKCE_STORAGE_KEY = "orchestra:oauth:pkce:v1";
const DEFAULT_SESSION_STORAGE_KEY = "orchestra:oauth:session:v1";
const DEFAULT_PKCE_TTL_MS = 10 * 60 * 1000;

export function createBrowserOAuthTokenProvider(
  options: BrowserOAuthTokenProviderOptions,
): OrchestraBrowserOAuthTokenProvider {
  const rawOptions = options as unknown as Record<string, unknown>;
  if ("clientSecret" in rawOptions && rawOptions.clientSecret) {
    throw new Error("oauth: browser OAuth provider must not accept clientSecret");
  }
  const clientId = options.clientId?.trim();
  if (!clientId) throw new Error("oauth: clientId is required");

  const issuer = options.issuer?.trim().replace(/\/+$/, "");
  const authorizeUrl = validateHttpUrl(
    options.authorizeUrl ?? (issuer ? `${issuer}/authorize` : ""),
    "authorizeUrl",
    true,
  );
  const tokenUrl = validateHttpUrl(options.tokenUrl ?? (issuer ? `${issuer}/oauth/token` : ""), "tokenUrl", true);
  const revocationUrl = options.revocationUrl
    ? validateHttpUrl(options.revocationUrl, "revocationUrl", true)
    : issuer
      ? validateHttpUrl(`${issuer}/oauth/revoke`, "revocationUrl", true)
      : undefined;
  const redirectUri = validateHttpUrl(options.redirectUri ?? resolveDefaultRedirectUri(), "redirectUri", true);

  const resource = options.resource?.trim() || undefined;
  const scope = options.scope?.trim() || undefined;
  const dpopKeyStore = options.dpopKeyStore ?? createIndexedDBDPoPKeyStore();
  const dpopKeyId = options.dpopKeyId;
  const pkceStorage = options.pkceStorage ?? resolveDefaultPkceStorage();
  const pkceStorageKey = options.pkceStorageKey?.trim() || DEFAULT_PKCE_STORAGE_KEY;
  const pkceTtlMs = options.pkceTtlMs ?? DEFAULT_PKCE_TTL_MS;
  const persistedSessionStorage = resolveDefaultSessionStorage(options.sessionStorage);
  const sessionStorageKey = options.sessionStorageKey?.trim() || DEFAULT_SESSION_STORAGE_KEY;
  const timeoutMs = options.timeoutMs ?? DEFAULT_TOKEN_TIMEOUT_MS;
  const maxBytes = options.maxBytes ?? DEFAULT_TOKEN_MAX_BYTES;
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const nowFn = options.now ?? (() => new Date());
  const navigateFn =
    options.navigate ??
    ((url: string) => {
      if (!globalThis.location || typeof globalThis.location.assign !== "function") {
        throw new Error("oauth: window.location.assign is unavailable for full-page navigation");
      }
      globalThis.location.assign(url);
    });

  let cachedDPoPKey: DPoPKeyPair | undefined;
  let session: BrowserOAuthSession | undefined;
  let sessionHydrated = false;
  let tokenEndpointNonce: string | undefined;
  let inFlightRefresh: Promise<string> | undefined;
  let refreshAtMs = 0;
  const recentSecrets: string[] = [];

  function rememberSecret(secret?: string): void {
    if (!secret || recentSecrets.includes(secret)) return;
    if (recentSecrets.length >= 12) recentSecrets.shift();
    recentSecrets.push(secret);
  }

  function redactAll(text: string, ...extra: (string | undefined)[]): string {
    return redactValues(text, [...recentSecrets, ...extra]);
  }

  function persistSession(next: BrowserOAuthSession | undefined): void {
    session = next;
    sessionHydrated = true;
    if (next) {
      rememberSecret(next.accessToken);
      rememberSecret(next.refreshToken);
    }
    if (!persistedSessionStorage) return;
    if (!next) {
      persistedSessionStorage.removeItem(sessionStorageKey);
      return;
    }
    persistedSessionStorage.setItem(sessionStorageKey, JSON.stringify(next));
  }

  function hydrateSession(): BrowserOAuthSession | undefined {
    if (sessionHydrated) return session;
    sessionHydrated = true;
    if (!persistedSessionStorage) return session;
    const raw = persistedSessionStorage.getItem(sessionStorageKey);
    if (!raw) return undefined;
    try {
      const parsed = JSON.parse(raw) as Partial<BrowserOAuthSession>;
      if (!isSafeToken(parsed.accessToken) || typeof parsed.expiresAtMs !== "number") {
        persistedSessionStorage.removeItem(sessionStorageKey);
        return undefined;
      }
      session = {
        accessToken: parsed.accessToken,
        tokenType: normalizeTokenType(parsed.tokenType),
        expiresAtMs: parsed.expiresAtMs,
        refreshToken: isSafeToken(parsed.refreshToken) ? parsed.refreshToken : undefined,
        scope: typeof parsed.scope === "string" ? parsed.scope : undefined,
        dpopThumbprint: typeof parsed.dpopThumbprint === "string" ? parsed.dpopThumbprint : undefined,
      };
      rememberSecret(session.accessToken);
      rememberSecret(session.refreshToken);
      return session;
    } catch {
      persistedSessionStorage.removeItem(sessionStorageKey);
      return undefined;
    }
  }

  async function ensureDPoPKey(): Promise<DPoPKeyPair> {
    if (cachedDPoPKey) return cachedDPoPKey;
    cachedDPoPKey = await dpopKeyStore.getOrCreate(dpopKeyId);
    return cachedDPoPKey;
  }

  function computeRefreshAtMs(expiresAtMs: number, expiresInSec?: number): number {
    if (options.refreshSkewMs !== undefined) return expiresAtMs - Math.max(0, options.refreshSkewMs);
    const leadMs =
      expiresInSec !== undefined
        ? Math.min(DEFAULT_REFRESH_LEAD_CAP_MS, Math.floor((expiresInSec * 1000) / 5))
        : DEFAULT_REFRESH_LEAD_CAP_MS;
    return expiresAtMs - leadMs;
  }

  async function exchangeTokenForm(
    form: URLSearchParams,
    previousRefreshToken: string | undefined,
    extraSecrets: (string | undefined)[],
  ): Promise<BrowserOAuthSession> {
    const dpopKey = await ensureDPoPKey();
    const postCtx = {
      tokenUrl,
      form,
      dpopKey,
      timeoutMs,
      maxBytes,
      userAgent: options.userAgent,
      fetchImpl,
      nowFn,
      onNonce: (n: string) => {
        tokenEndpointNonce = n;
      },
      rememberSecret,
      redactAll,
      extraSecrets,
    };
    let result = await postTokenFormOnce({ ...postCtx, nonce: tokenEndpointNonce });
    if (result.nextNonce) {
      result = await postTokenFormOnce({ ...postCtx, nonce: result.nextNonce });
    }
    const status = result.status ?? 0;
    const parsed = result.response;
    if (!parsed || status < 200 || status >= 300) {
      if (status === 400 && parsed?.error === "invalid_grant") {
        persistSession(undefined);
        refreshAtMs = 0;
      }
      const errCode = parsed?.error
        ? ` (${redactAll(parsed.error, parsed.access_token, parsed.refresh_token, ...extraSecrets)})`
        : "";
      throw new Error(`oauth: token endpoint returned HTTP ${status || 500}${errCode}`);
    }
    const accessToken = parsed.access_token?.trim();
    if (!isSafeToken(accessToken)) throw new Error("oauth: token response missing valid access_token");
    if (typeof parsed.expires_in !== "number" || !Number.isFinite(parsed.expires_in) || parsed.expires_in <= 0) {
      throw new Error("oauth: token response missing positive expires_in");
    }
    const nextRefresh = parsed.refresh_token?.trim() || previousRefreshToken;
    const expiresAtMs = nowFn().getTime() + parsed.expires_in * 1000;
    const nextSession: BrowserOAuthSession = {
      accessToken,
      tokenType: normalizeTokenType(parsed.token_type),
      expiresAtMs,
      refreshToken: isSafeToken(nextRefresh) ? nextRefresh : undefined,
      scope: parsed.scope?.trim() || scope,
      dpopThumbprint: await computeJwkThumbprint(dpopKey.publicJwk),
    };
    persistSession(nextSession);
    refreshAtMs = computeRefreshAtMs(expiresAtMs, parsed.expires_in);
    return nextSession;
  }

  async function refreshAccessToken(): Promise<string> {
    const rt = hydrateSession()?.refreshToken;
    if (!rt) throw new Error("oauth: not authenticated (no refresh token available)");
    const form = new URLSearchParams({ grant_type: "refresh_token", refresh_token: rt, client_id: clientId });
    if (resource) form.set("resource", resource);
    if (scope) form.set("scope", scope);
    return (await exchangeTokenForm(form, rt, [rt])).accessToken;
  }

  async function buildAuthorizeUrl(reqOpts?: BuildAuthorizeUrlOptions): Promise<AuthorizeRequest> {
    const dpopKey = await ensureDPoPKey();
    const dpopJkt = await computeJwkThumbprint(dpopKey.publicJwk);
    const pkce = await generatePKCEPair();
    const state = generateRandomState();
    rememberSecret(pkce.codeVerifier);

    const tx: PendingPKCETransaction = {
      state,
      codeVerifier: pkce.codeVerifier,
      redirectUri,
      createdAtMs: nowFn().getTime(),
      ...(reqOpts?.returnTo ? { returnTo: reqOpts.returnTo } : {}),
    };
    pkceStorage.setItem(pkceStorageKey, JSON.stringify(tx));

    const url = new URL(authorizeUrl);
    url.searchParams.set("response_type", "code");
    url.searchParams.set("client_id", clientId);
    url.searchParams.set("redirect_uri", redirectUri);
    url.searchParams.set("code_challenge", pkce.codeChallenge);
    url.searchParams.set("code_challenge_method", pkce.codeChallengeMethod);
    url.searchParams.set("state", state);
    url.searchParams.set("dpop_jkt", dpopJkt);
    if (resource) url.searchParams.set("resource", resource);
    if (scope) url.searchParams.set("scope", scope);
    if (reqOpts?.extraParams) {
      for (const [k, v] of Object.entries(reqOpts.extraParams)) url.searchParams.set(k, v);
    }
    return {
      url: url.toString(),
      state,
      codeChallenge: pkce.codeChallenge,
      codeChallengeMethod: "S256",
      redirectUri,
      dpopJkt,
    };
  }

  async function login(reqOpts?: BuildAuthorizeUrlOptions): Promise<AuthorizeRequest> {
    const authReq = await buildAuthorizeUrl(reqOpts);
    navigateFn(authReq.url);
    return authReq;
  }

  async function handleCallback(callbackUrl?: string): Promise<BrowserOAuthSession> {
    const rawUrl = callbackUrl ?? globalThis.location?.href;
    if (!rawUrl) throw new Error("oauth: callbackUrl is required when window.location.href is unavailable");
    const parsed = new URL(rawUrl);
    const errCode = parsed.searchParams.get("error")?.trim();
    const errDesc = parsed.searchParams.get("error_description")?.trim();
    const code = parsed.searchParams.get("code")?.trim();
    const returnedState = parsed.searchParams.get("state")?.trim() ?? "";
    rememberSecret(code);

    const rawTx = pkceStorage.getItem(pkceStorageKey);
    pkceStorage.removeItem(pkceStorageKey);

    if (errCode) {
      const detail = errDesc ? `: ${redactAll(errDesc, code)}` : "";
      throw new Error(`oauth: authorization server returned ${redactAll(errCode, code)}${detail}`);
    }
    if (!rawTx) throw new Error("oauth: missing pending PKCE transaction");
    let tx: PendingPKCETransaction;
    try {
      tx = JSON.parse(rawTx) as PendingPKCETransaction;
    } catch {
      throw new Error("oauth: corrupted pending PKCE transaction");
    }
    rememberSecret(tx.codeVerifier);
    if (!tx.state || !tx.codeVerifier || !tx.redirectUri) {
      throw new Error("oauth: incomplete pending PKCE transaction");
    }
    if (nowFn().getTime() - tx.createdAtMs > pkceTtlMs) throw new Error("oauth: pending PKCE transaction expired");
    if (!returnedState || !constantTimeEqual(returnedState, tx.state)) {
      throw new Error("oauth: callback state mismatch");
    }
    if (!code) throw new Error("oauth: callback missing authorization code");

    const form = new URLSearchParams({
      grant_type: "authorization_code",
      code,
      redirect_uri: tx.redirectUri,
      client_id: clientId,
      code_verifier: tx.codeVerifier,
    });
    if (resource) form.set("resource", resource);
    return exchangeTokenForm(form, undefined, [code, tx.codeVerifier]);
  }

  async function signOut(signOutOpts?: BrowserSignOutOptions): Promise<void> {
    const current = hydrateSession();
    pkceStorage.removeItem(pkceStorageKey);
    persistSession(undefined);
    refreshAtMs = 0;

    const errors: Error[] = [];
    const revoke = async (token: string, hint: "refresh_token" | "access_token") => {
      if (!revocationUrl) return;
      try {
        await revokeTokenAtEndpoint({
          revocationUrl,
          clientId,
          token,
          hint,
          timeoutMs,
          userAgent: options.userAgent,
          fetchImpl,
          redactAll,
        });
      } catch (err) {
        errors.push(err instanceof Error ? err : new Error(`oauth: revoke ${hint} failed`));
      }
    };
    if (current?.refreshToken) await revoke(current.refreshToken, "refresh_token");
    if (current?.accessToken) await revoke(current.accessToken, "access_token");
    if (signOutOpts?.clearDPoPKey) {
      cachedDPoPKey = undefined;
      await dpopKeyStore.clear(dpopKeyId);
    }
    if (errors.length > 0) throw new Error(errors.map((e) => e.message).join("; "));
  }

  const provider = (async (): Promise<string> => {
    const current = hydrateSession();
    const nowMs = nowFn().getTime();
    if (current?.accessToken) {
      const effectiveRefreshAt = refreshAtMs > 0 ? refreshAtMs : computeRefreshAtMs(current.expiresAtMs);
      if (nowMs < effectiveRefreshAt) return current.accessToken;
    }
    if (!inFlightRefresh) {
      inFlightRefresh = refreshAccessToken().finally(() => {
        inFlightRefresh = undefined;
      });
    }
    return inFlightRefresh;
  }) as OrchestraBrowserOAuthTokenProvider;

  provider.invalidate = (_params?: Record<string, unknown>, rejectedToken?: string): void => {
    const current = hydrateSession();
    if (!current) return;
    if (!rejectedToken || current.accessToken === rejectedToken) {
      refreshAtMs = 0;
      persistSession(current.refreshToken ? { ...current, expiresAtMs: 0 } : undefined);
    }
  };
  provider.getTokenType = (): string => hydrateSession()?.tokenType ?? "DPoP";
  provider.signDPoPProof = async (method: string, url: string, accessToken: string, nonce?: string) => {
    const proof = await signDPoPProof({
      keyPair: await ensureDPoPKey(),
      method,
      url,
      accessToken,
      nonce,
      now: nowFn(),
    });
    rememberSecret(proof);
    return proof;
  };
  provider.redact = (text: string): string => redactAll(text);
  provider.buildAuthorizeUrl = buildAuthorizeUrl;
  provider.login = login;
  provider.handleCallback = handleCallback;
  provider.getSession = (): BrowserOAuthSession | undefined => hydrateSession();
  provider.isAuthenticated = (): boolean => {
    const current = hydrateSession();
    return Boolean(current && (nowFn().getTime() < current.expiresAtMs || current.refreshToken));
  };
  provider.signOut = signOut;
  provider.getDPoPThumbprint = async (): Promise<string> => computeJwkThumbprint((await ensureDPoPKey()).publicJwk);

  return provider;
}
