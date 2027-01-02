import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { createOrchestraClient, generateDPoPKeyPair } from "../dist/index.js";

function decodeJwtPart(token, index) {
  const raw = token.split(".")[index];
  const padded = raw.replace(/-/g, "+").replace(/_/g, "/") + "=".repeat((4 - (raw.length % 4)) % 4);
  return JSON.parse(Buffer.from(padded, "base64").toString("utf8"));
}

describe("OrchestraClient.requestResponse", () => {
  it("shares DPoP nonce cache with requestJson, retries nonce challenge, and refreshes expired token on 401", async () => {
    const keyPair = await generateDPoPKeyPair("ES256");
    let currentToken = "at-stale-1";
    let invalidations = 0;
    const seen = [];

    const getAccessToken = Object.assign(async () => currentToken, {
      invalidate: async (_params, rejected) => {
        invalidations += 1;
        if (rejected === "at-stale-1") {
          currentToken = "at-fresh-2";
        }
      },
    });

    let streamCalls = 0;
    const fetchImpl = async (input, init = {}) => {
      const url = typeof input === "string" ? input : input.url;
      const headers = new Headers(init.headers);
      const dpop = headers.get("dpop");
      const payload = dpop ? decodeJwtPart(dpop, 1) : null;
      seen.push({ url, authz: headers.get("authorization"), accept: headers.get("accept"), nonce: payload?.nonce });

      if (url.includes("/v1/telemetry/events")) {
        streamCalls += 1;
        if (streamCalls === 1) {
          return new Response("", {
            status: 401,
            headers: {
              "WWW-Authenticate": 'DPoP error="use_dpop_nonce"',
              "DPoP-Nonce": "shared-nonce-99",
            },
          });
        }
        if (streamCalls === 2) {
          return new Response("", {
            status: 401,
            headers: { "WWW-Authenticate": 'DPoP error="invalid_token"' },
          });
        }
        const encoder = new TextEncoder();
        const body = new ReadableStream({
          start(controller) {
            controller.enqueue(encoder.encode('data: {"id":"evt-1"}\n\n'));
            controller.close();
          },
        });
        return new Response(body, {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        });
      }

      if (url.includes("/v1/telemetry/overview")) {
        return new Response(
          JSON.stringify({ snapshot_cursor: "cur-1", systems: 2, queued_jobs: 0, awaiting_approval_jobs: 0 }),
          { status: 200, headers: { "Content-Type": "application/json" } },
        );
      }

      return new Response("not found", { status: 404 });
    };

    const client = createOrchestraClient({
      baseUrl: "https://cluster.example.test",
      getAccessToken,
      dpopKey: keyPair,
      fetchImpl,
      timeoutMs: 1000,
    });

    const controller = new AbortController();
    const { response, token } = await client.requestResponse("GET", "/v1/telemetry/events", {
      query: { cursor: "evt-0" },
      headers: { Accept: "text/event-stream" },
      signal: controller.signal,
      timeoutMs: null,
    });

    assert.equal(response.status, 200);
    assert.equal(token, "at-fresh-2");
    assert.equal(streamCalls, 3);
    assert.equal(invalidations, 1);
    assert.equal(seen[0].accept, "text/event-stream");
    assert.equal(seen[0].nonce, undefined);
    assert.equal(seen[1].nonce, "shared-nonce-99");
    assert.equal(seen[1].authz, "DPoP at-stale-1");
    assert.equal(seen[2].nonce, "shared-nonce-99");
    assert.equal(seen[2].authz, "DPoP at-fresh-2");

    const text = await response.text();
    assert.match(text, /evt-1/);

    // Subsequent requestJson reuses the cached DPoP-Nonce from requestResponse.
    await client.requestJson("GET", "/v1/telemetry/overview");
    assert.equal(seen[3].nonce, "shared-nonce-99");
    assert.equal(seen[3].accept, "application/json");
  });

  it("keeps long-lived response open when timeoutMs is null and forwards caller AbortSignal", async () => {
    let capturedSignal;
    const fetchImpl = async (_input, init = {}) => {
      capturedSignal = init.signal;
      return new Response("ok", { status: 200, headers: { "Content-Type": "text/event-stream" } });
    };

    const client = createOrchestraClient({
      baseUrl: "https://cluster.example.test",
      getAccessToken: () => "tok-123",
      fetchImpl,
      timeoutMs: 10,
    });

    const controller = new AbortController();
    const { response } = await client.requestResponse("GET", "/v1/telemetry/events", {
      accept: "text/event-stream",
      signal: controller.signal,
      timeoutMs: null,
    });

    assert.equal(response.status, 200);
    assert.equal(capturedSignal, controller.signal);
    assert.equal(capturedSignal.aborted, false);
    controller.abort();
    assert.equal(capturedSignal.aborted, true);
  });
});
