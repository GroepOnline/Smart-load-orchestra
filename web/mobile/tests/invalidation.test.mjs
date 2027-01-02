import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const sdkDistEntry = path.resolve(mobileRoot, "../../packages/orchestra-sdk/dist/index.js");

async function loadInvalidationModules() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "orchestra-mobile-invalidation-"));
  const outFile = path.join(tmpDir, "bundle.mjs");
  await build({
    stdin: {
      contents: `
        export * from "./src/lib/api.ts";
        export * from "./src/lib/store-invalidation.ts";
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

function makeSampleOnboardingStatus(rev = 1) {
  return {
    bootstrapped: true,
    config_revision: rev,
    etag: `"rev-${rev}"`,
    dispatch_mode: "shadow",
    pools: [{ id: "polp_1", name: "default" }],
    profiles: [{ id: "prf_1", timeout_sec: 3600, cache_policy: "none" }],
    source_count: rev,
    system_count: 1,
    online_system_count: 1,
    rule_count: rev,
    readiness_hints: [],
  };
}

function waitMs(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("slicesForTelemetryEvent routes events to minimal affected resource slices", async () => {
  const { mod, cleanup } = await loadInvalidationModules();
  try {
    // Keepalive ping triggers zero requests.
    assert.deepEqual(mod.slicesForTelemetryEvent("telemetry.ping", "runners"), []);
    assert.deepEqual(mod.slicesForTelemetryEvent("TELEMETRY.PING", "overview"), []);

    // Job, attempt, and DLQ events fetch only jobs + overview (2 requests vs 6).
    assert.deepEqual(mod.slicesForTelemetryEvent("job.queued", "runners"), ["jobs", "overview"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("attempt.started", "runners"), ["jobs", "overview"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("dlq.enqueued", "approvals"), ["jobs", "overview"]);

    // System and registration events fetch only systems + overview (2 requests vs 6).
    assert.deepEqual(mod.slicesForTelemetryEvent("system.updated", "queue"), ["systems", "overview"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("registration.approved", "queue"), ["systems", "overview"]);

    // Approval events always invalidate approvals + jobs so BottomNav badge stays fresh on every tab.
    assert.deepEqual(mod.slicesForTelemetryEvent("approval.requested", "runners"), ["approvals", "jobs"]);

    // Lease events fetch only leases (1 request).
    assert.deepEqual(mod.slicesForTelemetryEvent("lease.renewed", "runners"), ["leases"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("exclusive_lease.released", "overview"), ["leases"]);

    // Config & onboarding events fetch only onboardingStatus (1 request).
    for (const evType of [
      "config.imported",
      "onboarding.updated",
      "platform_policy.updated",
      "pool.created",
      "execution_profile.updated",
      "source.created",
      "rule.updated",
      "rules.reordered",
    ]) {
      assert.deepEqual(mod.slicesForTelemetryEvent(evType, "runners"), ["onboardingStatus"], evType);
    }

    // Unrecognized events fall back to overview + active tab slices.
    assert.deepEqual(mod.slicesForTelemetryEvent("custom.unknown", "runners"), ["overview", "systems", "leases"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("custom.unknown", "queue"), ["overview", "jobs"]);
    assert.deepEqual(mod.slicesForTelemetryEvent("custom.unknown", "approvals"), ["overview", "approvals"]);
    assert.deepEqual(mod.slicesForTelemetryEvent(undefined, "overview"), ["overview", "systems", "jobs", "approvals"]);
  } finally {
    cleanup();
  }
});

test("refresh coordinator ignores telemetry.ping and fetches only affected HTTP endpoints per event", async () => {
  const { mod, cleanup } = await loadInvalidationModules();
  try {
    const requestedPaths = [];
    let currentOnboarding = makeSampleOnboardingStatus(1);
    const api = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: async (input, init) => {
        const url = new URL(typeof input === "string" ? input : input.url);
        requestedPaths.push(url.pathname);
        if (url.pathname === "/v1/telemetry/overview") {
          return new Response(
            JSON.stringify({ snapshot_cursor: "cur-1", systems: 2, queued_jobs: 3, awaiting_approval_jobs: 1 }),
            { status: 200, headers: { "Content-Type": "application/json" } },
          );
        }
        if (url.pathname === "/v1/control/onboarding/status") {
          const inm = new Headers(init?.headers).get("if-none-match");
          if (inm === currentOnboarding.etag) {
            return new Response(null, { status: 304, headers: { ETag: currentOnboarding.etag } });
          }
          return new Response(JSON.stringify(currentOnboarding), {
            status: 200,
            headers: { "Content-Type": "application/json", ETag: currentOnboarding.etag },
          });
        }
        return new Response(JSON.stringify({ items: [] }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      },
    });
    api.setToken("operator-token");

    const state = {
      activeTab: "runners",
      overview: null,
      systems: [],
      jobs: [],
      approvals: [],
      leases: [],
      onboardingStatus: null,
      onboardingError: null,
      persistCount: 0,
    };

    const coordinator = mod.createRefreshCoordinator({
      debounceMs: 20,
      hasAuth: () => api.hasAuth(),
      getActiveTab: () => state.activeTab,
      fetchSlice: mod.createApiSliceFetcher(api, {
        setOverview: (v) => (state.overview = v),
        setSystems: (v) => (state.systems = v),
        setJobs: (v) => (state.jobs = v),
        setApprovals: (v) => (state.approvals = v),
        setLeases: (v) => (state.leases = v),
        getOnboardingStatus: () => state.onboardingStatus,
        setOnboarding: (status, error) => {
          state.onboardingStatus = status;
          state.onboardingError = error;
        },
      }),
      applyOverview: (next) => {
        state.overview = next;
      },
      setLoading: () => {},
      syncAuthState: () => {},
      persistSnapshot: () => {
        state.persistCount++;
      },
      onUnauthenticated: () => {},
      onError: (err) => {
        throw err;
      },
    });

    // 1. telemetry.ping triggers 0 HTTP calls.
    coordinator.handleEvent({ type: "telemetry.ping" });
    await waitMs(40);
    assert.deepEqual(requestedPaths, []);

    // 2. job.queued triggers only jobs + overview (2 requests instead of 6).
    coordinator.handleEvent({ type: "job.queued" });
    await waitMs(40);
    assert.deepEqual([...requestedPaths].sort(), ["/v1/control/jobs", "/v1/telemetry/overview"]);
    assert.equal(requestedPaths.length, 2);

    // 3. system.updated triggers only systems + overview (2 requests instead of 6).
    requestedPaths.length = 0;
    coordinator.handleEvent({ type: "system.updated" });
    await waitMs(40);
    assert.deepEqual([...requestedPaths].sort(), ["/v1/control/systems", "/v1/telemetry/overview"]);
    assert.equal(requestedPaths.length, 2);

    // 4. Coalescing multiple events within the debounce window deduplicates overlapping slices.
    requestedPaths.length = 0;
    coordinator.handleEvent({ type: "job.queued" });
    coordinator.handleEvent({ type: "system.updated" });
    coordinator.handleEvent({ type: "lease.renewed" });
    await waitMs(40);
    assert.deepEqual([...requestedPaths].sort(), [
      "/v1/control/exclusive-leases",
      "/v1/control/jobs",
      "/v1/control/systems",
      "/v1/telemetry/overview",
    ]);

    // 5. Initial full refresh populates onboardingStatus; subsequent resync does NOT call getOverview
    // and persists snapshot exactly once.
    requestedPaths.length = 0;
    await coordinator.refreshAll();
    assert.equal(requestedPaths.length, 6);
    assert.equal(state.onboardingStatus?.etag, '"rev-1"');

    requestedPaths.length = 0;
    state.persistCount = 0;
    const resyncedOverview = { snapshot_cursor: "cur-resync", systems: 4, queued_jobs: 0, awaiting_approval_jobs: 0 };
    await coordinator.handleOverviewResync(resyncedOverview);
    assert.deepEqual(state.overview, resyncedOverview);
    assert.equal(
      requestedPaths.includes("/v1/telemetry/overview"),
      false,
      "onOverviewResync must never call GET /v1/telemetry/overview",
    );
    assert.equal(requestedPaths.length, 5);
    assert.equal(state.persistCount, 1, "onOverviewResync must coalesce persistSnapshot to a single write");
    assert.equal(state.onboardingStatus?.etag, '"rev-1"', "304 Not Modified must preserve cached OnboardingStatus");

    // 6. When ConfigRevision advances on server, next onboarding refresh loads new revision.
    currentOnboarding = makeSampleOnboardingStatus(2);
    requestedPaths.length = 0;
    coordinator.handleEvent({ type: "config.imported" });
    await waitMs(40);
    assert.deepEqual(requestedPaths, ["/v1/control/onboarding/status"]);
    assert.equal(state.onboardingStatus?.config_revision, 2);
    assert.equal(state.onboardingStatus?.etag, '"rev-2"');
  } finally {
    cleanup();
  }
});

test("refresh coordinator prevents overlapping in-flight refreshes for the same slice", async () => {
  const { mod, cleanup } = await loadInvalidationModules();
  try {
    let activeJobFetches = 0;
    let maxConcurrentJobFetches = 0;
    let totalJobFetches = 0;
    let releaseFirstFetch;

    const coordinator = mod.createRefreshCoordinator({
      debounceMs: 10,
      hasAuth: () => true,
      getActiveTab: () => "queue",
      fetchSlice: async (slice) => {
        if (slice === "jobs") {
          totalJobFetches++;
          activeJobFetches++;
          maxConcurrentJobFetches = Math.max(maxConcurrentJobFetches, activeJobFetches);
          if (totalJobFetches === 1) {
            await new Promise((resolve) => {
              releaseFirstFetch = resolve;
            });
          }
          activeJobFetches--;
        }
      },
      applyOverview: () => {},
      setLoading: () => {},
      syncAuthState: () => {},
      persistSnapshot: () => {},
      onUnauthenticated: () => {},
      onError: (err) => {
        throw err;
      },
    });

    const first = coordinator.refreshSlices(["jobs"]);
    // Trigger another jobs refresh while the first is still in flight.
    const second = coordinator.refreshSlices(["jobs"]);
    assert.equal(maxConcurrentJobFetches, 1, "same slice must not overlap in-flight");
    releaseFirstFetch();
    await Promise.all([first, second]);
    // Wait for deferred follow-up flush of the dirty slice.
    await waitMs(30);
    assert.equal(maxConcurrentJobFetches, 1);
    assert.equal(totalJobFetches, 2, "dirty slice queued during in-flight refresh should flush once settled");
  } finally {
    cleanup();
  }
});

test("fetchOnboardingStatus sends If-None-Match and preserves cached status on 304 Not Modified", async () => {
  const { mod, cleanup } = await loadInvalidationModules();
  try {
    const seenHeaders = [];
    const cached = makeSampleOnboardingStatus(3);
    const updated = makeSampleOnboardingStatus(4);
    let serverRev = 3;

    const api = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      fetchImpl: async (_input, init) => {
        const inm = new Headers(init?.headers).get("if-none-match");
        seenHeaders.push(inm);
        const current = serverRev === 3 ? cached : updated;
        if (inm === current.etag) {
          return new Response(null, { status: 304, headers: { ETag: current.etag } });
        }
        return new Response(JSON.stringify(current), {
          status: 200,
          headers: { "Content-Type": "application/json", ETag: current.etag },
        });
      },
    });
    api.setToken("operator-token");

    // 304 Not Modified preserves cached object with no error.
    const res304 = await api.fetchOnboardingStatus(cached);
    assert.equal(seenHeaders[0], '"rev-3"');
    assert.equal(res304.error, null);
    assert.equal(res304.status, cached);

    // Advancing ConfigRevision returns 200 OK with updated status.
    serverRev = 4;
    const res200 = await api.fetchOnboardingStatus(cached);
    assert.equal(seenHeaders[1], '"rev-3"');
    assert.equal(res200.error, null);
    assert.equal(res200.status?.config_revision, 4);
    assert.equal(res200.status?.etag, '"rev-4"');
  } finally {
    cleanup();
  }
});
