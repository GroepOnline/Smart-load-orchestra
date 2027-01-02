import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";

const mobileRoot = path.resolve(import.meta.dirname, "..");

test("JobSheet loads single-request diagnostics and preserves Cancel/Retry actions", () => {
  const sheetSrc = fs.readFileSync(path.join(mobileRoot, "src/components/JobSheet.svelte"), "utf8");
  const lines = sheetSrc.split("\n").length;
  assert.ok(lines <= 500, `JobSheet.svelte has ${lines} lines (> 500)`);
  assert.match(sheetSrc, /store\s*\.getJobDiagnostics\(/, "JobSheet must call store.getJobDiagnostics");
  assert.match(sheetSrc, /Sidecars/, "JobSheet must render Sidecars section");
  assert.match(sheetSrc, /DAG Outputs/, "JobSheet must render DAG Outputs section");
  assert.match(sheetSrc, /Cache Telemetry/, "JobSheet must render Cache Telemetry section");
  assert.match(sheetSrc, /Latest Attempt Logs/, "JobSheet must render Latest Attempt Logs section");
  assert.match(sheetSrc, /Loading execution diagnostics/, "JobSheet must render loading state");
  assert.match(sheetSrc, /Retry diagnostics/, "JobSheet must render error retry state");
  assert.match(sheetSrc, /Cancel Job/, "JobSheet must preserve Cancel Job action");
  assert.match(sheetSrc, /Retry Job/, "JobSheet must preserve Retry Job action");
});

test("Orchestra SDK getJobDiagnostics issues a single GET request with log_tail_lines", async () => {
  const { createOrchestraClient } = await import("@groeponline/orchestra-sdk");
  const calls = [];
  const client = createOrchestraClient({
    baseUrl: "http://127.0.0.1:8080",
    allowLoopbackHttp: true,
    userAgent: "chefgroep-exec-mobile-pwa/0.1.0",
    getAccessToken: () => "test-token",
    fetchImpl: async (input, init) => {
      calls.push({ url: String(input), method: init?.method ?? "GET" });
      return new Response(
        JSON.stringify({
          job_id: "job_01",
          revision: 2,
          state: "failed",
          priority: 10,
          created_at: "2026-01-01T00:00:00Z",
          updated_at: "2026-01-01T00:01:00Z",
          cache_store_id: "csh_01",
          attempts: [],
          latest_attempt_logs: [{ offset: 0, message: "boom" }],
          log_tail_truncated: false,
          outputs_truncated: false,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    },
  });
  const res = await client.getJobDiagnostics({ job_id: "job_01" }, { query: { log_tail_lines: 100 } });
  assert.equal(calls.length, 1, "must perform exactly one HTTP request");
  assert.equal(calls[0].method, "GET");
  assert.equal(calls[0].url, "http://127.0.0.1:8080/v1/telemetry/jobs/job_01/diagnostics?log_tail_lines=100");
  assert.equal(res.data.job_id, "job_01");
  assert.equal(res.data.cache_store_id, "csh_01");
});

test("MobileApiClient wires getJobDiagnostics to single telemetry diagnostics endpoint", () => {
  const apiSrc = fs.readFileSync(path.join(mobileRoot, "src/lib/api.ts"), "utf8");
  assert.match(apiSrc, /sdk\.getJobDiagnostics<JobDiagnostics>/, "api.ts must delegate to sdk.getJobDiagnostics");
  const sdkTelemetry = fs.readFileSync(
    path.resolve(mobileRoot, "../../packages/orchestra-sdk/src/generated-telemetry.ts"),
    "utf8",
  );
  assert.match(
    sdkTelemetry,
    /GetJobDiagnostics:.*\/v1\/telemetry\/jobs\/\{job_id\}\/diagnostics/,
    "generated-telemetry.ts must define GetJobDiagnostics path",
  );
});
