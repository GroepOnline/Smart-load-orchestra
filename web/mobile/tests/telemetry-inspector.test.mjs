import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const sdkDistEntry = path.resolve(mobileRoot, "../../packages/orchestra-sdk/dist/index.js");

async function loadTelemetryModules() {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "orchestra-mobile-telemetry-test-"));
  const outFile = path.join(tmpDir, "bundle.mjs");
  await build({
    stdin: {
      contents: `
        export * from "./src/lib/api.ts";
        export * from "./src/lib/telemetry-format.ts";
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

test("telemetry-format helpers format bytes, hit rates, durations, redaction, and log truncation", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  try {
    assert.equal(mod.formatBytes(undefined), "—");
    assert.equal(mod.formatBytes(0), "0 B");
    assert.equal(mod.formatBytes(1536), "1.5 KB");
    assert.equal(mod.formatBytes(5 * 1024 * 1024), "5.0 MB");

    assert.equal(mod.formatHitRate(undefined), "—");
    assert.equal(mod.formatHitRate(0.845), "84.5%");

    assert.equal(mod.formatDurationMs(undefined), "—");
    assert.equal(mod.formatDurationMs(420), "420ms");
    assert.equal(mod.formatDurationMs(2350), "2.4s");
    assert.equal(mod.formatDurationMs(135000), "2m 15s");

    assert.equal(mod.computeAttemptHitRate({ hits: 3, misses: 1, remote_hits: 1, remote_misses: 0 }), 0.8);
    assert.equal(mod.computeAttemptHitRate({ hits: 0, misses: 0 }), undefined);
    assert.equal(
      mod.hasOverviewCacheTelemetry({
        hits: 0,
        misses: 0,
        remote_hits: 0,
        remote_misses: 0,
        remote_download_bytes: 0,
        remote_upload_bytes: 0,
      }),
      false,
    );
    assert.equal(
      mod.hasOverviewCacheTelemetry({
        hits: 2,
        misses: 0,
        remote_hits: 0,
        remote_misses: 0,
        remote_download_bytes: 0,
        remote_upload_bytes: 0,
      }),
      true,
    );

    const secret = mod.redactAndTruncateValue("API_TOKEN", "super-secret-value");
    assert.equal(secret.redacted, true);
    assert.doesNotMatch(secret.text, /super-secret-value/);

    const longVal = mod.redactAndTruncateValue("BUILD_SHA", "a".repeat(200), 32);
    assert.equal(longVal.redacted, false);
    assert.equal(longVal.truncated, true);
    assert.equal(longVal.text.length, 33);

    const rawLogs = Array.from({ length: 100 }, (_, i) => ({
      offset: i + 1,
      message: i === 99 ? "x".repeat(300) : `line ${i + 1}`,
    }));
    const logView = mod.truncateLogLines(rawLogs, 20, 40);
    assert.equal(logView.omittedCount, 80);
    assert.equal(logView.lines.length, 20);
    assert.equal(logView.lines[0].offset, 81);
    assert.equal(logView.truncatedLines, 1);
    assert.match(logView.lines[19].message, /\[truncated\]$/);
  } finally {
    cleanup();
  }
});

test("MobileApiClient listJobAttempts and getAttemptLogs invoke telemetry SDK endpoints", async () => {
  const { mod, cleanup } = await loadTelemetryModules();
  const requests = [];
  const fetchImpl = async (url, init = {}) => {
    requests.push({ url: String(url), method: init.method ?? "GET", headers: init.headers });
    const u = new URL(String(url));
    if (u.pathname === "/v1/telemetry/jobs/job_01J00000000000000000000001/attempts") {
      return new Response(
        JSON.stringify({
          items: [
            {
              id: "att_01J00000000000000000000001",
              revision: 2,
              created_at: "2027-01-01T00:00:00Z",
              updated_at: "2027-01-01T00:00:05Z",
              job_id: "job_01J00000000000000000000001",
              system_id: "sys_01J00000000000000000000001",
              state: "succeeded",
              measured_duration_ms: 4200,
              cache_telemetry: {
                hits: 4,
                misses: 1,
                remote_hits: 2,
                remote_misses: 0,
                remote_download_bytes: 2048,
                remote_upload_bytes: 512,
                remote_latency_ms: 19,
              },
              outputs: { image_digest: "sha256:abc", deploy_token: "secret" },
            },
          ],
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    if (u.pathname === "/v1/telemetry/attempts/att_01J00000000000000000000001/logs") {
      return new Response(
        JSON.stringify({
          items: [
            { offset: 1, message: "starting build" },
            { offset: 2, message: "build complete" },
          ],
          next_cursor: "2",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    return new Response("not found", { status: 404 });
  };

  try {
    const client = mod.createMobileApiClient({
      origin: "http://127.0.0.1:8080",
      fetchImpl,
    });
    client.setToken("test-operator-token");

    const attRes = await client.listJobAttempts("job_01J00000000000000000000001");
    assert.equal(attRes.items.length, 1);
    assert.equal(attRes.items[0].id, "att_01J00000000000000000000001");
    assert.equal(attRes.items[0].outputs.image_digest, "sha256:abc");

    const logRes = await client.getAttemptLogs("att_01J00000000000000000000001", "0");
    assert.equal(logRes.items.length, 2);
    assert.equal(logRes.next_cursor, "2");
    assert.ok(
      requests.some((r) => r.url.includes("/v1/telemetry/attempts/att_01J00000000000000000000001/logs?cursor=0")),
    );
  } finally {
    cleanup();
  }
});

test("JobSheet exposes 4-tab inspector with Cancel/Retry footer and OverviewTab renders cache card", () => {
  const jobSheet = fs.readFileSync(path.join(mobileRoot, "src/components/JobSheet.svelte"), "utf8");
  assert.match(jobSheet, /role="tablist"/);
  assert.match(jobSheet, /Summary/);
  assert.match(jobSheet, /Attempts & Logs/);
  assert.match(jobSheet, /Sidecars & Outputs/);
  assert.match(jobSheet, /Cache/);
  assert.match(jobSheet, /Cancel Job/);
  assert.match(jobSheet, /Retry Job/);

  const overviewTab = fs.readFileSync(path.join(mobileRoot, "src/components/OverviewTab.svelte"), "utf8");
  assert.match(overviewTab, /Build Cache &amp; Sidecars/);
  assert.match(overviewTab, /No cache telemetry recorded yet\./);
});
