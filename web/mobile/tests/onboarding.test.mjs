import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const sdkDistEntry = path.resolve(mobileRoot, "../../packages/orchestra-sdk/dist/index.js");

async function loadMobileApiModule() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "orchestra-mobile-onboard-"));
  const outFile = path.join(tmpDir, "bundle.mjs");
  await build({
    stdin: {
      contents: `
        export * from "./src/lib/api.ts";
        export { readCachedSnapshot } from "./src/lib/api-helpers.ts";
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

test("describeApiError surfaces actionable guidance for OAuth error codes", async () => {
  const { mod, cleanup } = await loadMobileApiModule();
  try {
    const invalidScope = mod.describeApiError(
      new Error("oauth: authorization server returned invalid_scope: scope control:lease:worker not allowed"),
    );
    assert.match(invalidScope, /invalid_scope/);
    assert.match(invalidScope, /CHEF_MOBILE_UI_CLIENT_ID/);

    const unauthorizedClient = mod.describeApiError(
      new Error("oauth: authorization server returned unauthorized_client: client not public"),
    );
    assert.match(unauthorizedClient, /unauthorized_client/);
    assert.match(unauthorizedClient, /CHEF_MOBILE_UI_CLIENT_ID/);

    const redirectMismatch = mod.describeApiError(
      new Error("oauth: authorization server returned redirect_uri_mismatch: uri not registered"),
    );
    assert.match(redirectMismatch, /redirect_uri_mismatch/);
    assert.match(redirectMismatch, /\/app\/auth\/callback/);

    const accessDenied = mod.describeApiError(new Error("oauth: authorization server returned access_denied"));
    assert.match(accessDenied, /access_denied/);

    const otherCode = mod.describeApiError(new Error("oauth: authorization server returned temporarily_unavailable"));
    assert.match(otherCode, /temporarily_unavailable/);

    const embeddedKeyword = mod.describeApiError(
      new Error("oauth: authorization server returned temporarily_unavailable: invalid_scope"),
    );
    assert.equal(typeof embeddedKeyword, "string");
    assert.match(embeddedKeyword, /temporarily_unavailable/);
    assert.doesNotMatch(embeddedKeyword, /invalid_scope/);

    const tokenErr = mod.describeApiError(new Error("oauth: token endpoint returned HTTP 400 (invalid_scope)"));
    assert.match(tokenErr, /invalid_scope/);
    assert.match(tokenErr, /CHEF_MOBILE_UI_CLIENT_ID/);

    for (const protoKey of ["constructor", "__proto__", "toString"]) {
      const result = mod.describeApiError(new Error(`oauth: authorization server returned ${protoKey}`));
      assert.equal(typeof result, "string", `expected string for ${protoKey}`);
      assert.match(result, new RegExp(protoKey, "i"));
    }

    const generic = mod.describeApiError(new Error("oauth: callback state mismatch"));
    assert.equal(generic, "Sign-in could not be completed. Please try signing in again.");
  } finally {
    cleanup();
  }
});

test("fetchClusterSnapshot loads GET /v1/control/onboarding/status and tolerates 403/404/503 and malformed payloads", async () => {
  const { mod, cleanup } = await loadMobileApiModule();
  try {
    const sampleStatus = {
      bootstrapped: false,
      config_revision: 0,
      etag: '"rev-0"',
      dispatch_mode: "shadow",
      pools: [],
      profiles: [],
      source_count: 0,
      system_count: 0,
      online_system_count: 0,
      rule_count: 0,
      readiness_hints: [
        "Cluster is not bootstrapped yet; start chef-server with --bootstrap-write once against an empty Valkey store.",
        "No online execution systems registered; enroll a runner with chef-runner --enroll and approve it with chef-cli enrollment approve.",
      ],
    };

    const makeFetch = (onboardingHandler) => async (input) => {
      const url = typeof input === "string" ? input : input.url;
      if (url.endsWith("/v1/control/onboarding/status")) {
        return onboardingHandler();
      }
      if (url.endsWith("/v1/telemetry/overview")) {
        return new Response(
          JSON.stringify({ snapshot_cursor: "cur-0", systems: 1, queued_jobs: 2, awaiting_approval_jobs: 0 }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      if (url.endsWith("/v1/control/systems")) {
        return new Response(JSON.stringify({ items: [{ id: "sys-1", status: "online" }] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    // 200 OK populates onboardingStatus and readiness_hints.
    const apiOk = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: makeFetch(
        () =>
          new Response(JSON.stringify(sampleStatus), { status: 200, headers: { "Content-Type": "application/json" } }),
      ),
    });
    apiOk.setToken("operator-token");
    const snapOk = await apiOk.fetchClusterSnapshot();
    assert.equal(snapOk.onboardingStatus?.bootstrapped, false);
    assert.equal(snapOk.onboardingStatus?.readiness_hints.length, 2);
    assert.equal(snapOk.onboardingError, null);
    assert.equal(mod.needsOnboarding(snapOk.onboardingStatus), true);

    // 403 Forbidden and 404 Not Found degrade gracefully to null with no error diagnostic.
    for (const status of [403, 404]) {
      const apiFallback = mod.createMobileApiClient({
        origin: "https://cluster.example.test",
        fetchImpl: makeFetch(
          () =>
            new Response(JSON.stringify({ status, title: "Unavailable" }), {
              status,
              headers: { "Content-Type": "application/problem+json" },
            }),
        ),
      });
      apiFallback.setToken("operator-token");
      const snap = await apiFallback.fetchClusterSnapshot();
      assert.equal(snap.onboardingStatus, null, `expected null onboardingStatus on HTTP ${status}`);
      assert.equal(snap.onboardingError, null);
      assert.equal(snap.overview.snapshot_cursor, "cur-0");
      assert.equal(snap.systems.length, 1);
      assert.equal(mod.needsOnboarding(snap.onboardingStatus), false);
    }

    // 503 Service Unavailable on onboarding does NOT discard overview/lists and records a diagnostic.
    const apiOutage = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: makeFetch(
        () =>
          new Response(JSON.stringify({ status: 503, title: "Service Unavailable", detail: "onboarding store down" }), {
            status: 503,
            headers: { "Content-Type": "application/problem+json" },
          }),
      ),
    });
    apiOutage.setToken("operator-token");
    const snapOutage = await apiOutage.fetchClusterSnapshot();
    assert.equal(snapOutage.onboardingStatus, null);
    assert.match(snapOutage.onboardingError ?? "", /onboarding store down/);
    assert.equal(snapOutage.overview.snapshot_cursor, "cur-0");
    assert.equal(snapOutage.systems.length, 1);

    // 401 Unauthorized on onboarding still rejects so session expiration triggers sign-in.
    const apiUnauth = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: makeFetch(
        () =>
          new Response(JSON.stringify({ status: 401, title: "Unauthorized" }), {
            status: 401,
            headers: { "Content-Type": "application/problem+json" },
          }),
      ),
    });
    apiUnauth.setToken("expired-token");
    await assert.rejects(
      () => apiUnauth.fetchClusterSnapshot(),
      (err) => mod.isAuthError(err),
    );

    // 200 OK with empty or incomplete JSON is treated as unavailable, never as unbootstrapped/shadow.
    const apiIncomplete = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: makeFetch(() => new Response("{}", { status: 200, headers: { "Content-Type": "application/json" } })),
    });
    apiIncomplete.setToken("operator-token");
    const snapIncomplete = await apiIncomplete.fetchClusterSnapshot();
    assert.equal(snapIncomplete.onboardingStatus, null);
    assert.ok(snapIncomplete.onboardingError);
    assert.equal(mod.needsOnboarding({}), false);
    assert.equal(mod.parseOnboardingStatus({ ...sampleStatus, dispatch_mode: "unknown" }), null);
    assert.equal(mod.parseOnboardingStatus({ ...sampleStatus, online_system_count: -1 }), null);
    assert.equal(mod.parseOnboardingStatus({ ...sampleStatus, readiness_hints: [123] }), null);

    // Cached snapshot ingress rejects malformed onboardingStatus payloads.
    const storeMap = new Map();
    const prevStorage = globalThis.localStorage;
    globalThis.localStorage = {
      getItem: (k) => (storeMap.has(k) ? storeMap.get(k) : null),
      setItem: (k, v) => storeMap.set(k, String(v)),
      removeItem: (k) => storeMap.delete(k),
    };
    try {
      storeMap.set(
        "orchestra_mobile_snapshot_v1",
        JSON.stringify({
          updatedAt: "2027-01-02T00:00:00Z",
          overview: null,
          systems: [],
          jobs: [],
          approvals: [],
          leases: [],
          onboardingStatus: {},
        }),
      );
      const cached = mod.readCachedSnapshot();
      assert.equal(cached?.onboardingStatus, null);
    } finally {
      globalThis.localStorage = prevStorage;
    }

    // Fully ready cluster does not need onboarding.
    assert.equal(
      mod.needsOnboarding({
        ...sampleStatus,
        bootstrapped: true,
        online_system_count: 2,
        source_count: 1,
      }),
      false,
    );
  } finally {
    cleanup();
  }
});

test("canMutateWorkerLeases keeps leases read-only for operator OAuth sessions without worker lease scope", async () => {
  const { mod, cleanup } = await loadMobileApiModule();
  try {
    assert.equal(
      mod.canMutateWorkerLeases({
        mode: "oauth",
        scope: "control:read control:write control:approve control:lease:deploy",
      }),
      false,
    );
    assert.equal(
      mod.canMutateWorkerLeases({
        mode: "oauth",
        scope: "control:read control:lease:worker",
      }),
      true,
    );
    assert.equal(mod.canMutateWorkerLeases({ mode: "manual", scope: "" }), true);
    assert.equal(mod.canMutateWorkerLeases({ mode: "none", scope: "" }), false);
  } finally {
    cleanup();
  }
});

test("AuthSheet, OnboardingCard, RunnerSheet, OverviewTab, and RunnersTab wire setup and onboarding UI", () => {
  const authSheet = fs.readFileSync(path.join(mobileRoot, "src/components/AuthSheet.svelte"), "utf8");
  const onboardingCard = fs.readFileSync(path.join(mobileRoot, "src/components/OnboardingCard.svelte"), "utf8");
  const runnerSheet = fs.readFileSync(path.join(mobileRoot, "src/components/RunnerSheet.svelte"), "utf8");
  const overviewTab = fs.readFileSync(path.join(mobileRoot, "src/components/OverviewTab.svelte"), "utf8");
  const runnersTab = fs.readFileSync(path.join(mobileRoot, "src/components/RunnersTab.svelte"), "utf8");

  assert.match(authSheet, /CHEF_MOBILE_UI_CLIENT_ID/);
  assert.match(authSheet, /CHEF_BOOTSTRAP_OIDC_ISSUER/);
  assert.match(authSheet, /\/app\/auth\/callback/);
  assert.match(authSheet, /<details[\s\S]*Manual token/);

  assert.match(onboardingCard, /class="title-row"/);
  assert.match(onboardingCard, /Runners Online/);
  assert.doesNotMatch(onboardingCard, /dispatch_mode \|\| "shadow"/);
  assert.match(onboardingCard, /readiness_hints/);
  assert.match(onboardingCard, /status\.bootstrapped/);
  assert.match(onboardingCard, /status\.online_system_count/);
  assert.match(onboardingCard, /status\.source_count/);
  assert.doesNotMatch(onboardingCard, /<button[\s>]/i, "OnboardingCard must remain read-only without mutating actions");

  assert.match(runnerSheet, /canMutateWorkerLeases\(store\.authState\)/);
  assert.match(runnerSheet, /\{#if lease && canMutateLease\}/);

  assert.match(overviewTab, /OnboardingCard/);
  assert.match(overviewTab, /needsOnboarding\(store\.onboardingStatus\)/);
  assert.match(runnersTab, /OnboardingCard/);
  assert.match(runnersTab, /needsOnboarding\(store\.onboardingStatus\)/);
});
