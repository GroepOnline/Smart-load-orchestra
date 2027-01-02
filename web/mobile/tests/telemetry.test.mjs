import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";
import { CLIENT_CONTEXT_HEADER, isValidTraceparent } from "../../../packages/orchestra-sdk/dist/index.js";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const sdkDistEntry = path.resolve(mobileRoot, "../../packages/orchestra-sdk/dist/index.js");

async function loadTelemetryModules() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "orchestra-mobile-telemetry-"));
  const outFile = path.join(tmpDir, "bundle.mjs");
  await build({
    stdin: {
      contents: `
        export * from "./src/lib/api.ts";
        export * from "./src/lib/client-context.ts";
        export * from "./src/lib/telemetry.ts";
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

test("client-context detects display_mode and viewport_class without PII", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  try {
    const standaloneCompact = mod.getMobileClientContext("0.1.0", {
      matchMedia: (q) => ({ matches: q === "(display-mode: standalone)" }),
      innerWidth: 390,
    });
    assert.deepEqual(standaloneCompact, {
      displayMode: "standalone",
      viewportClass: "compact",
      appVersion: "0.1.0",
    });

    const iosStandaloneMedium = mod.getMobileClientContext("0.2.0", {
      navigator: { standalone: true },
      innerWidth: 768,
    });
    assert.deepEqual(iosStandaloneMedium, {
      displayMode: "standalone",
      viewportClass: "medium",
      appVersion: "0.2.0",
    });

    const browserExpanded = mod.getMobileClientContext(undefined, { innerWidth: 1280 });
    assert.equal(browserExpanded.displayMode, "browser");
    assert.equal(browserExpanded.viewportClass, "expanded");
  } finally {
    cleanup();
  }
});

test("EU residency validation rejects US/non-EU PostHog and Sentry endpoints and fails open", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  try {
    assert.equal(mod.validatePostHogEUHost("https://eu.i.posthog.com"), "https://eu.i.posthog.com");
    assert.equal(mod.validatePostHogEUHost("https://k.chefgroep.online"), "https://k.chefgroep.online");
    assert.equal(mod.validatePostHogEUHost("https://us.i.posthog.com"), null);
    assert.equal(mod.validatePostHogEUHost("https://app.posthog.com"), null);

    assert.ok(mod.parseEUSentryDSN("https://pub123@o450000000.ingest.de.sentry.io/450000001"));
    assert.equal(mod.parseEUSentryDSN("https://pub123@o450000000.ingest.us.sentry.io/450000001"), null);
    assert.equal(mod.parseEUSentryDSN("https://pub123@o450000000.ingest.sentry.io/450000001"), null);

    let called = 0;
    const disabled = mod.createMobileTelemetry(
      {
        posthog_key: "phc_us",
        posthog_host: "https://us.i.posthog.com",
        sentry_dsn: "https://pub@o1.ingest.us.sentry.io/1",
      },
      {
        fetchImpl: async () => {
          called += 1;
          return new Response("", { status: 200 });
        },
      },
    );
    assert.equal(disabled.postHogEnabled, false);
    assert.equal(disabled.sentryEnabled, false);
    disabled.captureEvent("pwa_session_started");
    disabled.captureException(new Error("boom"));
    assert.equal(called, 0);

    // Offline/throwing fetch must fail open without throwing.
    const offline = mod.createMobileTelemetry(
      {
        posthog_key: "phc_eu",
        posthog_host: "https://eu.i.posthog.com",
        sentry_dsn: "https://pub@o1.ingest.de.sentry.io/1",
      },
      {
        fetchImpl: async () => {
          throw new Error("offline");
        },
      },
    );
    assert.doesNotThrow(() => {
      offline.captureEvent("pwa_session_started");
      offline.captureException(new Error("offline test"));
    });
  } finally {
    cleanup();
  }
});

test("EU browser PostHog and Sentry capture events, install hooks, and tags without PII or cookies", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  try {
    const requests = [];
    const listeners = new Map();
    const fakeWindow = {
      addEventListener: (type, fn) => listeners.set(type, fn),
      removeEventListener: (type) => listeners.delete(type),
    };

    const telemetry = mod.createMobileTelemetry(
      {
        posthog_key: "phc_eu_live",
        posthog_host: "https://eu.i.posthog.com",
        sentry_dsn: "https://pub123@o450000000.ingest.de.sentry.io/450000001",
        environment: "production",
        release: "0.1.0",
      },
      {
        fetchImpl: async (url, init) => {
          requests.push({ url, init });
          return new Response("", { status: 200 });
        },
        env: {
          matchMedia: (q) => ({ matches: q === "(display-mode: standalone)" }),
          innerWidth: 390,
        },
        eventTarget: fakeWindow,
      },
    );

    assert.equal(telemetry.postHogEnabled, true);
    assert.equal(telemetry.sentryEnabled, true);

    const detach = telemetry.attachWindowListeners();
    telemetry.captureEvent("pwa_session_started");
    listeners.get("beforeinstallprompt")?.({});
    listeners.get("appinstalled")?.({});
    telemetry.captureEvent("mobile_quick_action", {
      action: "approval_approve",
      email: "operator@example.com",
      user_agent: "SecretUA/1.0",
      note: "contact alice@example.com Bearer tok-secret",
    });
    telemetry.captureException(new Error("approve failed Bearer tok-secret"), {
      traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
      action: "Approval granted",
    });
    detach();
    assert.equal(listeners.size, 0);

    const phReqs = requests.filter((r) => r.url === "https://eu.i.posthog.com/capture/");
    assert.equal(phReqs.length, 4);
    for (const req of phReqs) {
      assert.equal(req.init.credentials, "omit");
      const body = JSON.parse(req.init.body);
      assert.equal(body.properties.$process_person_profile, false);
      assert.equal(body.properties.display_mode, "standalone");
      assert.equal(body.properties.viewport_class, "compact");
      assert.equal(body.properties.app_version, "0.1.0");
      assert.equal(body.properties.email, undefined);
      assert.equal(body.properties.user_agent, undefined);
    }
    const quickActionBody = JSON.parse(phReqs[3].init.body);
    assert.equal(quickActionBody.event, "mobile_quick_action");
    assert.equal(quickActionBody.properties.action, "approval_approve");
    assert.doesNotMatch(quickActionBody.properties.note, /alice@example\.com|tok-secret/);

    const sentryReqs = requests.filter((r) =>
      r.url.startsWith("https://o450000000.ingest.de.sentry.io/api/450000001/envelope/"),
    );
    assert.equal(sentryReqs.length, 1);
    assert.equal(sentryReqs[0].init.credentials, "omit");
    const lines = sentryReqs[0].init.body.split("\n");
    const event = JSON.parse(lines[2]);
    assert.equal(event.tags.display_mode, "standalone");
    assert.equal(event.tags.viewport_class, "compact");
    assert.equal(event.tags.client_release, "0.1.0");
    assert.equal(event.tags.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
    assert.doesNotMatch(event.exception.values[0].value, /tok-secret/);
  } finally {
    cleanup();
  }
});

test("MobileApiClient propagates traceparent and X-Chef-Client-Context on API requests", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  try {
    const seen = [];
    const client = mod.createMobileApiClient({
      origin: "https://cluster.example.test",
      authConfig: {
        oauth_enabled: false,
        scopes: [],
        redirect_path: "/app/auth/callback",
        telemetry: { release: "0.1.0" },
      },
      fetchImpl: async (url, init) => {
        seen.push({ url, headers: new Headers(init?.headers) });
        return new Response(JSON.stringify({ id: "job_1", state: "cancelled", revision: 2 }), {
          status: 200,
          headers: { "content-type": "application/json" },
        });
      },
    });
    client.setToken("manual-token-123");
    await client.cancelJob("job_1");

    assert.equal(seen.length, 1);
    assert.ok(isValidTraceparent(seen[0].headers.get("traceparent") ?? ""));
    const ctxHeader = seen[0].headers.get(CLIENT_CONTEXT_HEADER) ?? "";
    assert.match(ctxHeader, /display_mode=(browser|standalone|minimal-ui|fullscreen|window-controls-overlay|twa)/);
    assert.match(ctxHeader, /viewport_class=(compact|medium|expanded)/);
    assert.match(ctxHeader, /app_version=0\.1\.0/);
  } finally {
    cleanup();
  }
});
