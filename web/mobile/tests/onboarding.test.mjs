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
      contents: `export * from "./src/lib/api.ts";`,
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

    const generic = mod.describeApiError(new Error("oauth: callback state mismatch"));
    assert.equal(generic, "Sign-in could not be completed. Please try signing in again.");
  } finally {
    cleanup();
  }
});

test("fetchClusterSnapshot loads GET /v1/control/onboarding/status and tolerates 403/404", async () => {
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

    const makeFetch = (onboardingStatusCode) => async (input) => {
      const url = typeof input === "string" ? input : input.url;
      if (url.endsWith("/v1/control/onboarding/status")) {
        if (onboardingStatusCode === 200) {
          return new Response(JSON.stringify(sampleStatus), {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
        return new Response(JSON.stringify({ status: onboardingStatusCode, title: "Unavailable" }), {
          status: onboardingStatusCode,
          headers: { "Content-Type": "application/problem+json" },
        });
      }
      if (url.endsWith("/v1/telemetry/overview")) {
        return new Response(
          JSON.stringify({ snapshot_cursor: "cur-0", systems: 0, queued_jobs: 0, awaiting_approval_jobs: 0 }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "Content-Type": "application/json" },
      });
    };

    // 200 OK populates onboardingStatus and readiness_hints.
    const apiOk = mod.createMobileApiClient({ origin: "https://cluster.example.test", fetchImpl: makeFetch(200) });
    apiOk.setToken("operator-token");
    const snapOk = await apiOk.fetchClusterSnapshot();
    assert.equal(snapOk.onboardingStatus?.bootstrapped, false);
    assert.equal(snapOk.onboardingStatus?.readiness_hints.length, 2);
    assert.equal(mod.needsOnboarding(snapOk.onboardingStatus), true);

    // 403 Forbidden and 404 Not Found degrade gracefully to null.
    for (const status of [403, 404]) {
      const apiFallback = mod.createMobileApiClient({
        origin: "https://cluster.example.test",
        fetchImpl: makeFetch(status),
      });
      apiFallback.setToken("operator-token");
      const snap = await apiFallback.fetchClusterSnapshot();
      assert.equal(snap.onboardingStatus, null, `expected null onboardingStatus on HTTP ${status}`);
      assert.equal(snap.overview.snapshot_cursor, "cur-0");
      assert.equal(mod.needsOnboarding(snap.onboardingStatus), false);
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

test("AuthSheet, OnboardingCard, OverviewTab, and RunnersTab wire setup and onboarding UI", () => {
  const authSheet = fs.readFileSync(path.join(mobileRoot, "src/components/AuthSheet.svelte"), "utf8");
  const onboardingCard = fs.readFileSync(path.join(mobileRoot, "src/components/OnboardingCard.svelte"), "utf8");
  const overviewTab = fs.readFileSync(path.join(mobileRoot, "src/components/OverviewTab.svelte"), "utf8");
  const runnersTab = fs.readFileSync(path.join(mobileRoot, "src/components/RunnersTab.svelte"), "utf8");

  assert.match(authSheet, /CHEF_MOBILE_UI_CLIENT_ID/);
  assert.match(authSheet, /CHEF_BOOTSTRAP_OIDC_ISSUER/);
  assert.match(authSheet, /\/app\/auth\/callback/);
  assert.match(authSheet, /<details[\s\S]*Manual token/);

  assert.match(onboardingCard, /readiness_hints/);
  assert.match(onboardingCard, /status\.bootstrapped/);
  assert.match(onboardingCard, /status\.online_system_count/);
  assert.match(onboardingCard, /status\.source_count/);
  assert.doesNotMatch(onboardingCard, /<button[\s>]/i, "OnboardingCard must remain read-only without mutating actions");

  assert.match(overviewTab, /OnboardingCard/);
  assert.match(overviewTab, /needsOnboarding\(store\.onboardingStatus\)/);
  assert.match(runnersTab, /OnboardingCard/);
  assert.match(runnersTab, /needsOnboarding\(store\.onboardingStatus\)/);
});
