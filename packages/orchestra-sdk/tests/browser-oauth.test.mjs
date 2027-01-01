import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  computeAccessTokenHash,
  computeJwkThumbprint,
  computePKCEChallengeS256,
  createBrowserOAuthTokenProvider,
  createOrchestraClient,
  DEFAULT_BROWSER_CALLBACK_PATH,
  generateNonExtractableDPoPKeyPair,
  generatePKCEPair,
} from "../dist/index.js";

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem(key) {
      return map.has(key) ? map.get(key) : null;
    },
    setItem(key, value) {
      map.set(key, String(value));
    },
    removeItem(key) {
      map.delete(key);
    },
    size() {
      return map.size;
    },
  };
}

function createMemoryDPoPKeyStore() {
  const map = new Map();
  return {
    async load(keyId = "default") {
      return map.get(keyId);
    },
    async save(keyPair, keyId = "default") {
      if (keyPair.privateKey.extractable !== false) {
        throw new Error("expected non-extractable key");
      }
      map.set(keyId, keyPair);
    },
    async getOrCreate(keyId = "default") {
      if (!map.has(keyId)) {
        map.set(keyId, await generateNonExtractableDPoPKeyPair("ES256"));
      }
      return map.get(keyId);
    },
    async clear(keyId = "default") {
      if (keyId === "*") {
        map.clear();
      } else {
        map.delete(keyId);
      }
    },
  };
}

async function verifyDPoPProof(jwt) {
  const parts = jwt.split(".");
  assert.equal(parts.length, 3);
  const header = JSON.parse(Buffer.from(parts[0], "base64url").toString("utf8"));
  const payload = JSON.parse(Buffer.from(parts[1], "base64url").toString("utf8"));
  assert.equal(header.typ, "dpop+jwt");
  assert.equal(header.alg, "ES256");
  const pubKey = await globalThis.crypto.subtle.importKey(
    "jwk",
    header.jwk,
    { name: "ECDSA", namedCurve: "P-256" },
    false,
    ["verify"],
  );
  const ok = await globalThis.crypto.subtle.verify(
    { name: "ECDSA", hash: "SHA-256" },
    pubKey,
    Buffer.from(parts[2], "base64url"),
    new TextEncoder().encode(`${parts[0]}.${parts[1]}`),
  );
  assert.equal(ok, true, "DPoP signature must verify");
  return { header, payload, jkt: await computeJwkThumbprint(header.jwk) };
}

describe("@groeponline/orchestra-sdk browser OAuth 2.1 PKCE + DPoP", () => {
  it("generates RFC 7636 S256 PKCE challenges", async () => {
    // RFC 7636 Appendix B test vector
    const rfcVerifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
    const expectedChallenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
    assert.equal(await computePKCEChallengeS256(rfcVerifier), expectedChallenge);

    const pair = await generatePKCEPair();
    assert.equal(pair.codeChallengeMethod, "S256");
    assert.ok(pair.codeVerifier.length >= 43);
    assert.equal(await computePKCEChallengeS256(pair.codeVerifier), pair.codeChallenge);
  });

  it("rejects clientSecret in browser provider options", () => {
    assert.throws(
      () =>
        createBrowserOAuthTokenProvider({
          issuer: "https://auth.example.com",
          clientId: "orchestra-web",
          redirectUri: `https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}`,
          pkceStorage: createMemoryStorage(),
          dpopKeyStore: createMemoryDPoPKeyStore(),
          clientSecret: "never-allowed-in-browser",
        }),
      /must not accept clientSecret/,
    );
  });

  it("navigates full-page to /authorize with PKCE S256 + dpop_jkt and rejects state mismatch", async () => {
    const pkceStorage = createMemoryStorage();
    const sessionStorage = createMemoryStorage();
    const dpopKeyStore = createMemoryDPoPKeyStore();
    let navigatedUrl = "";

    const provider = createBrowserOAuthTokenProvider({
      issuer: "https://auth.example.com",
      clientId: "orchestra-web",
      redirectUri: `https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}`,
      resource: "https://orchestra.example.com",
      scope: "control:read control:write",
      pkceStorage,
      sessionStorage,
      dpopKeyStore,
      navigate: (url) => {
        navigatedUrl = url;
      },
    });

    const req = await provider.login();
    assert.equal(navigatedUrl, req.url);
    const parsed = new URL(navigatedUrl);
    assert.equal(parsed.origin + parsed.pathname, "https://auth.example.com/authorize");
    assert.equal(parsed.searchParams.get("response_type"), "code");
    assert.equal(parsed.searchParams.get("client_id"), "orchestra-web");
    assert.equal(parsed.searchParams.get("redirect_uri"), "https://app.example.com/app/auth/callback");
    assert.equal(parsed.searchParams.get("code_challenge_method"), "S256");
    assert.equal(parsed.searchParams.get("code_challenge"), req.codeChallenge);
    assert.equal(parsed.searchParams.get("state"), req.state);
    assert.equal(parsed.searchParams.get("resource"), "https://orchestra.example.com");
    assert.equal(parsed.searchParams.get("scope"), "control:read control:write");
    assert.equal(parsed.searchParams.get("dpop_jkt"), await provider.getDPoPThumbprint());

    await assert.rejects(
      () => provider.handleCallback(`https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}?code=abc&state=wrong`),
      /state mismatch/,
    );
    // Transaction is consumed on mismatch.
    assert.equal(pkceStorage.size(), 0);
  });

  it("handles code exchange with use_dpop_nonce retry, single-flight refresh rotation, reload persistence, redaction, and signOut revocation", async () => {
    const pkceStorage = createMemoryStorage();
    const sessionStorage = createMemoryStorage();
    const dpopKeyStore = createMemoryDPoPKeyStore();
    let nowMs = Date.parse("2027-01-01T12:00:00Z");
    const tokenCalls = [];
    const revokeCalls = [];
    let codeExchangeAttempts = 0;
    let refreshAttempts = 0;
    let expectedChallenge = "";
    let expectedJkt = "";

    const fetchImpl = async (url, init) => {
      const target = String(url);
      const form = new URLSearchParams(String(init.body ?? ""));
      if (target === "https://auth.example.com/oauth/token") {
        const dpopHdr = init.headers.dpop;
        assert.ok(typeof dpopHdr === "string", "expected DPoP header on token request");
        const verified = await verifyDPoPProof(dpopHdr);
        assert.equal(verified.jkt, expectedJkt);
        assert.equal(verified.payload.htm, "POST");
        assert.equal(verified.payload.htu, "https://auth.example.com/oauth/token");
        tokenCalls.push({ grant: form.get("grant_type"), nonce: verified.payload.nonce, form });

        if (form.get("grant_type") === "authorization_code") {
          codeExchangeAttempts += 1;
          assert.equal(await computePKCEChallengeS256(form.get("code_verifier")), expectedChallenge);
          assert.equal(form.get("code"), "auth-code-secret-1");
          assert.equal(form.get("resource"), "https://orchestra.example.com");
          if (codeExchangeAttempts === 1) {
            return new Response(JSON.stringify({ error: "use_dpop_nonce" }), {
              status: 400,
              headers: { "content-type": "application/json", "dpop-nonce": "as-nonce-1" },
            });
          }
          assert.equal(verified.payload.nonce, "as-nonce-1");
          return new Response(
            JSON.stringify({
              access_token: "at-initial-secret-1",
              refresh_token: "rt-initial-secret-1",
              token_type: "DPoP",
              expires_in: 60,
              scope: "control:read",
            }),
            { status: 200, headers: { "content-type": "application/json", "dpop-nonce": "as-nonce-2" } },
          );
        }

        if (form.get("grant_type") === "refresh_token") {
          refreshAttempts += 1;
          assert.equal(form.get("refresh_token"), "rt-initial-secret-1");
          assert.equal(verified.payload.nonce, "as-nonce-2");
          await new Promise((resolve) => setTimeout(resolve, 15));
          return new Response(
            JSON.stringify({
              access_token: "at-rotated-secret-2",
              refresh_token: "rt-rotated-secret-2",
              token_type: "DPoP",
              expires_in: 120,
            }),
            { status: 200, headers: { "content-type": "application/json" } },
          );
        }
      }

      if (target === "https://auth.example.com/oauth/revoke") {
        revokeCalls.push({
          token: form.get("token"),
          hint: form.get("token_type_hint"),
          clientId: form.get("client_id"),
        });
        return new Response("", { status: 200 });
      }

      throw new Error(`unexpected fetch to ${target}`);
    };

    const provider = createBrowserOAuthTokenProvider({
      issuer: "https://auth.example.com",
      clientId: "orchestra-web",
      redirectUri: `https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}`,
      resource: "https://orchestra.example.com",
      scope: "control:read",
      pkceStorage,
      sessionStorage,
      dpopKeyStore,
      fetchImpl,
      now: () => new Date(nowMs),
      navigate: () => {},
    });

    const authReq = await provider.login();
    expectedChallenge = authReq.codeChallenge;
    expectedJkt = authReq.dpopJkt;

    const session = await provider.handleCallback(
      `https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}?code=auth-code-secret-1&state=${encodeURIComponent(authReq.state)}`,
    );
    assert.equal(session.accessToken, "at-initial-secret-1");
    assert.equal(session.refreshToken, "rt-initial-secret-1");
    assert.equal(session.tokenType, "DPoP");
    assert.equal(codeExchangeAttempts, 2);

    // Reload persistence: new provider instance over same IndexedDB + sessionStorage.
    const reloadedProvider = createBrowserOAuthTokenProvider({
      issuer: "https://auth.example.com",
      clientId: "orchestra-web",
      redirectUri: `https://app.example.com${DEFAULT_BROWSER_CALLBACK_PATH}`,
      resource: "https://orchestra.example.com",
      scope: "control:read",
      pkceStorage,
      sessionStorage,
      dpopKeyStore,
      fetchImpl,
      now: () => new Date(nowMs),
    });
    assert.equal(reloadedProvider.isAuthenticated(), true);
    assert.equal(await reloadedProvider(), "at-initial-secret-1");

    // Works seamlessly with createOrchestraClient using DPoP proofs signed by the persisted key.
    const client = createOrchestraClient({
      baseUrl: "https://orchestra.example.com",
      getAccessToken: reloadedProvider,
      fetchImpl: async (url, init) => {
        assert.equal(init.headers.authorization, "DPoP at-initial-secret-1");
        const proof = await verifyDPoPProof(init.headers.dpop);
        assert.equal(proof.jkt, expectedJkt);
        assert.equal(proof.payload.ath, await computeAccessTokenHash("at-initial-secret-1"));
        assert.equal(proof.payload.htu, String(url));
        return new Response(JSON.stringify({ items: [] }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      },
    });
    const pools = await client.listPools();
    assert.deepEqual(pools.data, { items: [] });

    // Advance time past refresh skew and trigger concurrent single-flight refresh.
    nowMs += 55_000;
    const [t1, t2, t3] = await Promise.all([provider(), provider(), provider()]);
    assert.equal(t1, "at-rotated-secret-2");
    assert.equal(t2, "at-rotated-secret-2");
    assert.equal(t3, "at-rotated-secret-2");
    assert.equal(refreshAttempts, 1, "concurrent refreshes must coalesce into a single request");
    assert.equal(provider.getSession()?.refreshToken, "rt-rotated-secret-2");

    // Redaction covers access token, refresh token, and authorization code.
    const redacted = provider.redact(
      "leak at-initial-secret-1 rt-initial-secret-1 at-rotated-secret-2 rt-rotated-secret-2 auth-code-secret-1",
    );
    assert.ok(!redacted.includes("at-initial-secret-1"));
    assert.ok(!redacted.includes("rt-initial-secret-1"));
    assert.ok(!redacted.includes("at-rotated-secret-2"));
    assert.ok(!redacted.includes("rt-rotated-secret-2"));
    assert.ok(!redacted.includes("auth-code-secret-1"));

    // Sign-out revokes both refresh_token and access_token and clears local state + DPoP key.
    await provider.signOut({ clearDPoPKey: true });
    assert.equal(provider.isAuthenticated(), false);
    assert.equal(provider.getSession(), undefined);
    assert.equal(await dpopKeyStore.load(), undefined);
    assert.deepEqual(revokeCalls, [
      { token: "rt-rotated-secret-2", hint: "refresh_token", clientId: "orchestra-web" },
      { token: "at-rotated-secret-2", hint: "access_token", clientId: "orchestra-web" },
    ]);
  });
});
