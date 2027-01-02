import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { createOrchestraClient } from "../../../packages/orchestra-sdk/dist/index.js";

const mobileRoot = path.resolve(import.meta.dirname, "..");

test("telemetry SDK listJobAttempts and getAttemptLogs decode cache_telemetry, outputs, and logs", async () => {
  const seen = [];
  const fetchImpl = async (url, init) => {
    seen.push({ url: String(url), method: init?.method ?? "GET" });
    if (String(url).includes("/v1/telemetry/jobs/job_01/attempts")) {
      return new Response(
        JSON.stringify({
          items: [
            {
              id: "att_01",
              job_id: "job_01",
              system_id: "sys_01",
              state: "succeeded",
              outcome_class: "success",
              cache_telemetry: {
                hits: 10,
                misses: 2,
                remote_hits: 7,
                remote_misses: 1,
                remote_download_bytes: 4096,
                remote_upload_bytes: 1024,
                remote_latency_ms: 35,
              },
              outputs: { image_tag: "v1.0.0" },
            },
          ],
          next_cursor: "att_01",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    if (String(url).includes("/v1/telemetry/attempts/att_01/logs")) {
      return new Response(
        JSON.stringify({
          items: [
            { offset: 0, message: "starting build" },
            { offset: 1, message: "cache hit 7/8" },
          ],
          next_cursor: "2",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    }
    return new Response("not found", { status: 404 });
  };

  const sdk = createOrchestraClient({
    baseUrl: "http://127.0.0.1:8080",
    allowLoopbackHttp: true,
    userAgent: "chefgroep-exec-mobile-pwa/0.1.0",
    fetchImpl,
    getAccessToken: () => "test-token",
  });

  const attempts = await sdk.listJobAttempts({ job_id: "job_01" }, { query: { cursor: "att_00" } });
  assert.equal(attempts.data.items.length, 1);
  assert.equal(attempts.data.items[0].cache_telemetry.remote_hits, 7);
  assert.equal(attempts.data.items[0].outputs.image_tag, "v1.0.0");

  const logs = await sdk.getAttemptLogs({ attId: "att_01" }, { query: { cursor: "0" } });
  assert.equal(logs.data.items.length, 2);
  assert.equal(logs.data.next_cursor, "2");
  assert.equal(seen[0].url, "http://127.0.0.1:8080/v1/telemetry/jobs/job_01/attempts?cursor=att_00");
  assert.equal(seen[1].url, "http://127.0.0.1:8080/v1/telemetry/attempts/att_01/logs?cursor=0");
});

test("JobSheet.svelte fetches diagnostics lazily without N+1 calls in QueueTab or OverviewTab", () => {
  const jobSheet = fs.readFileSync(path.join(mobileRoot, "src/components/JobSheet.svelte"), "utf8");
  const attemptsPanel = fs.readFileSync(path.join(mobileRoot, "src/components/JobAttemptsPanel.svelte"), "utf8");
  const sidecarsPanel = fs.readFileSync(path.join(mobileRoot, "src/components/JobSidecarsPanel.svelte"), "utf8");
  const cachePanel = fs.readFileSync(path.join(mobileRoot, "src/components/JobCachePanel.svelte"), "utf8");
  const inspectorBundle = [jobSheet, attemptsPanel, sidecarsPanel, cachePanel].join("\n");
  const queueTab = fs.readFileSync(path.join(mobileRoot, "src/components/QueueTab.svelte"), "utf8");
  const overviewTab = fs.readFileSync(path.join(mobileRoot, "src/components/OverviewTab.svelte"), "utf8");

  assert.match(jobSheet, /getJobDiagnostics/, "JobSheet must call store.getJobDiagnostics");
  assert.match(inspectorBundle, /loadJobAttempts/, "JobSheet inspector must call store.loadJobAttempts");
  assert.match(inspectorBundle, /loadAttemptLogs/, "JobSheet inspector must call store.loadAttemptLogs");
  assert.match(jobSheet, /Sidecars/, "JobSheet must render Sidecars section");
  assert.match(jobSheet, /DAG Outputs/, "JobSheet must render DAG Outputs section");
  assert.match(jobSheet, /Cache Telemetry/, "JobSheet must render Attempts & Cache Telemetry section");
  assert.match(jobSheet, /Latest Attempt Logs/, "JobSheet must render Latest Attempt Logs section");
  assert.match(inspectorBundle, /Resolved .*Outputs/, "JobSheet inspector must render Resolved Outputs section");
  assert.match(inspectorBundle, /Cache/, "JobSheet inspector must render Cache section");
  assert.match(inspectorBundle, /Attempts & Logs/, "JobSheet inspector must render Attempts & Logs section");
  assert.doesNotMatch(
    queueTab,
    /getJobDiagnostics|listJobAttempts|loadJobAttempts/,
    "QueueTab must not issue N+1 diagnostics or listJobAttempts requests",
  );
  assert.doesNotMatch(
    overviewTab,
    /getJobDiagnostics|listJobAttempts|loadJobAttempts/,
    "OverviewTab must not issue N+1 diagnostics or listJobAttempts requests",
  );
});
