import assert from "node:assert/strict";
import test from "node:test";
import {
  CLIENT_CONTEXT_HEADER,
  createOrchestraClient,
  formatClientContextHeader,
  generateTraceparent,
  isValidTraceparent,
} from "../dist/index.js";

test("generateTraceparent produces valid W3C Trace Context headers", () => {
  const sampled = generateTraceparent(true);
  assert.ok(isValidTraceparent(sampled), `invalid traceparent: ${sampled}`);
  assert.ok(sampled.endsWith("-01"));

  const unsampled = generateTraceparent(false);
  assert.ok(isValidTraceparent(unsampled), `invalid traceparent: ${unsampled}`);
  assert.ok(unsampled.endsWith("-00"));

  assert.equal(isValidTraceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01"), false);
  assert.equal(isValidTraceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"), false);
  assert.equal(isValidTraceparent("invalid"), false);
});

test("formatClientContextHeader validates fields and strips invalid or PII-shaped values", () => {
  assert.equal(
    formatClientContextHeader({
      displayMode: "standalone",
      viewportClass: "compact",
      appVersion: "0.1.0",
    }),
    "display_mode=standalone;viewport_class=compact;app_version=0.1.0",
  );

  assert.equal(
    formatClientContextHeader({
      // @ts-expect-error testing runtime sanitization of invalid enum values
      displayMode: "evil-mode",
      // @ts-expect-error testing runtime sanitization of invalid viewport
      viewportClass: "4k",
      appVersion: "alice@example.com",
    }),
    undefined,
  );
});

test("createOrchestraClient attaches traceparent and bounded X-Chef-Client-Context", async () => {
  const captured = [];
  let viewport = "compact";

  const client = createOrchestraClient({
    baseUrl: "https://orchestra.example.test",
    getAccessToken: () => "tok-123",
    clientContext: () => ({
      displayMode: "standalone",
      viewportClass: viewport,
      appVersion: "0.1.0",
    }),
    fetchImpl: async (_url, init) => {
      captured.push(init?.headers ?? {});
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  await client.listJobs();
  viewport = "medium";
  await client.listJobs({
    headers: {
      Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    },
  });

  assert.equal(captured.length, 2);
  assert.ok(isValidTraceparent(captured[0].traceparent), `expected valid traceparent, got ${captured[0].traceparent}`);
  assert.equal(captured[0][CLIENT_CONTEXT_HEADER], "display_mode=standalone;viewport_class=compact;app_version=0.1.0");

  assert.equal(captured[1].Traceparent, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
  assert.equal(captured[1].traceparent, undefined);
  assert.equal(captured[1][CLIENT_CONTEXT_HEADER], "display_mode=standalone;viewport_class=medium;app_version=0.1.0");
});

test("createOrchestraClient omits X-Chef-Client-Context when unconfigured but still sends traceparent", async () => {
  const captured = [];
  const client = createOrchestraClient({
    baseUrl: "https://orchestra.example.test",
    getAccessToken: () => "tok-123",
    fetchImpl: async (_url, init) => {
      captured.push(init?.headers ?? {});
      return new Response(JSON.stringify({ items: [] }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  await client.listPools();
  assert.equal(captured.length, 1);
  assert.ok(isValidTraceparent(captured[0].traceparent));
  assert.equal(captured[0][CLIENT_CONTEXT_HEADER], undefined);
});
