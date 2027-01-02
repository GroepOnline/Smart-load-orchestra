import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";
import { generateNonExtractableDPoPKeyPair } from "../../../packages/orchestra-sdk/dist/index.js";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const sdkDistEntry = path.resolve(mobileRoot, "../../packages/orchestra-sdk/dist/index.js");

async function loadMobileModules() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "orchestra-mobile-test-"));
  const outFile = path.join(tmpDir, "bundle.mjs");
  await build({
    stdin: {
      contents: `
        export * from "./src/lib/api.ts";
        export * from "./src/lib/stream.ts";
      `,
      resolveDir: mobileRoot,
      loader: "ts",
    },
    bundle: true,
    format: "esm",
    platform: "neutral",
    outfile: outFile,
    alias: {
      "@groeponline/orchestra-sdk": sdkDistEntry,
    },
  });
  const mod = await import(pathToFileURL(outFile).href);
  return { mod, cleanup: () => fs.rmSync(tmpDir, { recursive: true, force: true }) };
}

function createMemoryStorage() {
  const map = new Map();
  return {
    getItem: (k) => (map.has(k) ? map.get(k) : null),
    setItem: (k, v) => {
      map.set(k, String(v));
    },
    removeItem: (k) => {
      map.delete(k);
    },
    snapshot: () => Object.fromEntries(map.entries()),
  };
}

function createMemoryDPoPKeyStore() {
  let stored = null;
  let clearCount = 0;
  return {
    async getOrCreate() {
      if (!stored) {
        stored = await generateNonExtractableDPoPKeyPair("ES256");
      }
      return stored;
    },
    async clear() {
      stored = null;
      clearCount += 1;
    },
    getClearCount: () => clearCount,
  };
}

function decodeJwtPart(token, index) {
  const raw = token.split(".")[index];
  const padded = raw.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (raw.length % 4)) % 4);
  return JSON.parse(Buffer.from(padded, "base64").toString("utf8"));
}

test("PKCE S256 login, /app/auth/callback exchange, REST DPoP proofs, and sign-out revocation", async () => {
  const { mod, cleanup } = await loadMobileModules();
  try {
    const pkceStorage = createMemoryStorage();
    const sessionStorage = createMemoryStorage();
    const dpopKeyStore = createMemoryDPoPKeyStore();
    const navigated = [];
    const seenRequests = [];

    const fetchImpl = async (input, init = {}) => {
      const url = typeof input === "string" ? input : input.url;
      const method = (init.method ?? "GET").toUpperCase();
      const headers = new Headers(init.headers);
      const body = typeof init.body === "string" ? init.body : "";
      seenRequests.push({ url, method, headers, body });

      if (url === "https://cluster.example.test/app/auth-config.json") {
        return new Response(
          JSON.stringify({
            oauth_enabled: true,
            issuer: "https://auth.example.test",
            client_id: "orchestra-mobile-public",
            resource: "https://cluster.example.test",
            scopes: ["orchestra:read", "orchestra:write"],
            redirect_path: "/app/auth/callback",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (url === "https://auth.example.test/oauth/token") {
        const dpop = headers.get("dpop");
        assert.ok(dpop, "token exchange must attach DPoP proof");
        const dpopHeader = decodeJwtPart(dpop, 0);
        assert.equal(dpopHeader.typ, "dpop+jwt");
        const form = new URLSearchParams(body);
        assert.equal(form.get("client_secret"), null, "public PKCE client must never send client_secret");
        assert.equal(form.get("grant_type"), "authorization_code");
        assert.equal(form.get("client_id"), "orchestra-mobile-public");
        assert.ok(form.get("code_verifier"), "code_verifier must be sent");
        return new Response(
          JSON.stringify({
            access_token: "at-initial-1",
            refresh_token: "rt-initial-1",
            token_type: "DPoP",
            expires_in: 300,
            scope: "orchestra:read orchestra:write",
          }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      if (url === "https://auth.example.test/oauth/revoke") {
        return new Response("", { status: 200 });
      }

      if (url.startsWith("https://cluster.example.test/v1/")) {
        const authz = headers.get("authorization") ?? "";
        const dpop = headers.get("dpop") ?? "";
        assert.ok(authz.startsWith("DPoP at-initial-1"), `expected DPoP auth header, got ${authz}`);
        assert.ok(dpop.length > 20, "REST call must include DPoP proof");
        const payload = decodeJwtPart(dpop, 1);
        assert.equal(payload.htm, method);
        assert.ok(payload.ath, "REST DPoP proof must bind access token hash (ath)");

        if (url.endsWith("/overview")) {
          return new Response(
            JSON.stringify({ snapshot_cursor: "cur-1", systems: 1, queued_jobs: 0, awaiting_approval_jobs: 0 }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        return new Response(JSON.stringify({ items: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }

      return new Response("not found", { status: 404 });
    };

    const api = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl,
      dpopKeyStore,
      pkceStorage,
      sessionStorage,
      navigate: (u) => navigated.push(u),
    });

    const cfg = await api.initAuthConfig();
    assert.equal(cfg.oauth_enabled, true);
    assert.equal(api.getAuthState().isOAuthEnabled, true);
    assert.equal(api.hasAuth(), false);

    // Initiate PKCE S256 login.
    const authReq = await api.login();
    assert.equal(navigated.length, 1);
    const authorizeUrl = new URL(navigated[0]);
    assert.equal(authorizeUrl.origin, "https://auth.example.test");
    assert.equal(authorizeUrl.searchParams.get("code_challenge_method"), "S256");
    assert.ok(authorizeUrl.searchParams.get("code_challenge"));
    assert.equal(authorizeUrl.searchParams.get("state"), authReq.state);
    assert.equal(authorizeUrl.searchParams.get("dpop_jkt"), authReq.dpopJkt);
    assert.equal(authorizeUrl.searchParams.get("redirect_uri"), "https://cluster.example.test/app/auth/callback");
    assert.equal(authorizeUrl.searchParams.get("client_secret"), null);

    // Complete /app/auth/callback exchange.
    const session = await api.handleAuthCallback(
      `https://cluster.example.test/app/auth/callback?code=auth-code-123&state=${encodeURIComponent(authReq.state)}`,
    );
    assert.equal(session.accessToken, "at-initial-1");
    assert.equal(session.tokenType, "DPoP");
    assert.ok(session.dpopThumbprint);
    assert.equal(api.hasAuth(), true);
    assert.equal(api.getAuthState().isDpopBound, true);

    // REST calls use DPoP proofs via createOrchestraClient.
    const snapshot = await api.fetchClusterSnapshot();
    assert.equal(snapshot.overview.systems, 1);

    // Sign out revokes refresh + access tokens and clears DPoP key store.
    await api.signOut();
    assert.equal(api.hasAuth(), false);
    assert.equal(dpopKeyStore.getClearCount(), 1);
    const revokeCalls = seenRequests.filter((r) => r.url === "https://auth.example.test/oauth/revoke");
    assert.equal(revokeCalls.length, 2, "must revoke both refresh_token and access_token");
  } finally {
    cleanup();
  }
});

test("SSE connectSse signs DPoP proofs, retries DPoP-Nonce 401, and refreshes expired tokens on 401", async () => {
  const { mod, cleanup } = await loadMobileModules();
  try {
    const pkceStorage = createMemoryStorage();
    const sessionStorage = createMemoryStorage();
    const dpopKeyStore = createMemoryDPoPKeyStore();

    let sseAttempts = 0;
    let refreshCount = 0;

    const fetchImpl = async (input, init = {}) => {
      const url = typeof input === "string" ? input : input.url;
      const headers = new Headers(init.headers);
      const body = typeof init.body === "string" ? init.body : "";

      if (url === "https://auth.example.test/oauth/token") {
        const form = new URLSearchParams(body);
        if (form.get("grant_type") === "authorization_code") {
          return new Response(
            JSON.stringify({
              access_token: "at-stale-1",
              refresh_token: "rt-1",
              token_type: "DPoP",
              expires_in: 300,
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        if (form.get("grant_type") === "refresh_token") {
          refreshCount += 1;
          return new Response(
            JSON.stringify({
              access_token: "at-refreshed-2",
              refresh_token: "rt-2",
              token_type: "DPoP",
              expires_in: 300,
            }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
      }

      if (url.includes("/v1/telemetry/events")) {
        sseAttempts += 1;
        const authz = headers.get("authorization") ?? "";
        const dpop = headers.get("dpop") ?? "";
        assert.ok(dpop, "SSE request must attach DPoP proof");
        const payload = decodeJwtPart(dpop, 1);

        // Attempt 1: server challenges with DPoP-Nonce.
        if (sseAttempts === 1) {
          assert.equal(authz, "DPoP at-stale-1");
          return new Response("", {
            status: 401,
            headers: {
              "WWW-Authenticate": 'DPoP error="use_dpop_nonce"',
              "DPoP-Nonce": "sse-nonce-42",
            },
          });
        }

        // Attempt 2: client retried with nonce, server rejects stale token with 401 invalid_token.
        if (sseAttempts === 2) {
          assert.equal(authz, "DPoP at-stale-1");
          assert.equal(payload.nonce, "sse-nonce-42", "SSE retry must include server DPoP-Nonce");
          return new Response("", {
            status: 401,
            headers: {
              "WWW-Authenticate": 'DPoP error="invalid_token"',
            },
          });
        }

        // Attempt 3: client refreshed token and sent new DPoP proof + nonce.
        assert.equal(authz, "DPoP at-refreshed-2");
        assert.equal(payload.nonce, "sse-nonce-42");
        const encoder = new TextEncoder();
        const stream = new ReadableStream({
          start(controller) {
            controller.enqueue(encoder.encode('id: evt-1\ndata: {"id":"evt-1","type":"system.updated"}\n\n'));
            controller.close();
          },
        });
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }

      return new Response("not found", { status: 404 });
    };

    const api = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl,
      dpopKeyStore,
      pkceStorage,
      sessionStorage,
      navigate: () => {
        /* empty */
      },
      authConfig: {
        oauth_enabled: true,
        issuer: "https://auth.example.test",
        client_id: "orchestra-mobile-public",
        resource: "https://cluster.example.test",
        scopes: ["orchestra:read"],
        redirect_path: "/app/auth/callback",
      },
    });

    const authReq = await api.login();
    await api.handleAuthCallback(
      `https://cluster.example.test/app/auth/callback?code=code-sse&state=${encodeURIComponent(authReq.state)}`,
    );

    const modes = [];
    const events = [];
    await new Promise((resolve) => {
      const ctrl = mod.createTelemetryStream(api, {
        onModeChange: (m) => modes.push(m),
        onEvent: (e) => {
          events.push(e);
          ctrl.stop();
          resolve();
        },
      });
      ctrl.start();
    });

    assert.equal(sseAttempts, 3, "expected initial + nonce retry + refresh retry");
    assert.equal(refreshCount, 1, "expected exactly one token refresh");
    assert.ok(modes.includes("sse"), `expected sse mode, got ${modes.join(",")}`);
    assert.equal(events[0]?.id, "evt-1");
  } finally {
    cleanup();
  }
});

test("Auth UI components use plain operator copy and strip callback query params", () => {
  const authSheet = fs.readFileSync(path.join(mobileRoot, "src/components/AuthSheet.svelte"), "utf8");
  const topBar = fs.readFileSync(path.join(mobileRoot, "src/components/TopBar.svelte"), "utf8");
  const banner = fs.readFileSync(path.join(mobileRoot, "src/components/ReconnectBanner.svelte"), "utf8");
  const storeSrc = fs.readFileSync(path.join(mobileRoot, "src/lib/store.svelte.ts"), "utf8");

  for (const [name, src] of [
    ["AuthSheet.svelte", authSheet],
    ["TopBar.svelte", topBar],
    ["ReconnectBanner.svelte", banner],
  ]) {
    assert.doesNotMatch(
      src,
      /sessionStorage|localStorage|IndexedDB|PKCE|S256|code_challenge/i,
      `${name} must use plain operator copy`,
    );
  }
  assert.match(authSheet, /Sign in with OAuth/);
  assert.match(authSheet, /Sign out/);
  assert.match(authSheet, /<details[\s\S]*Manual token/);
  assert.match(storeSrc, /history\?\.replaceState\(\{\},\s*"",\s*"\/app"\)/);
});
