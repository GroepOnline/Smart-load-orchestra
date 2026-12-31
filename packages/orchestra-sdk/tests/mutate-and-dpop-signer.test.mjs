import assert from "node:assert/strict";
import test from "node:test";
import { createOrchestraClient, OrchestraClientError } from "../dist/index.js";

test("mutateJson validates method, interpolates pathParams, and sets Idempotency-Key", async () => {
  const seen = [];
  const client = createOrchestraClient({
    baseUrl: "https://orchestra.example",
    getAccessToken: () => "tok-write-123",
    fetchImpl: async (url, init) => {
      seen.push({ url: String(url), method: init.method, headers: init.headers, body: init.body });
      return new Response(JSON.stringify({ id: "job_1" }), {
        status: 201,
        headers: { "content-type": "application/json" },
      });
    },
  });

  const res = await client.mutateJson("POST", "/v1/control/jobs/{jobId}/cancel", {
    pathParams: { jobId: "job/42" },
    body: { reason: "operator" },
  });
  assert.deepEqual(res.data, { id: "job_1" });
  assert.equal(seen.length, 1);
  assert.equal(seen[0].url, "https://orchestra.example/v1/control/jobs/job%2F42/cancel");
  assert.equal(seen[0].method, "POST");
  assert.ok(seen[0].headers["idempotency-key"], "expected auto-generated Idempotency-Key");
  assert.equal(seen[0].body, JSON.stringify({ reason: "operator" }));

  const explicit = await client.mutateJson("PUT", "/v1/control/pools/{poolId}", {
    pathParams: { poolId: "pool_1" },
    idempotencyKey: "idem-explicit-1",
    body: { name: "gpu" },
  });
  assert.deepEqual(explicit.data, { id: "job_1" });
  assert.equal(seen[1].headers["idempotency-key"], "idem-explicit-1");

  await assert.rejects(
    () => client.mutateJson("GET", "/v1/control/jobs"),
    (err) =>
      err instanceof OrchestraClientError &&
      err.code === "orchestra_invalid_endpoint" &&
      err.status === 400,
  );
  await assert.rejects(
    () => client.mutateJson("DELETE", "/v1/control/jobs/{jobId}"),
    (err) =>
      err instanceof OrchestraClientError &&
      err.code === "orchestra_invalid_endpoint" &&
      err.status === 400,
  );
  await assert.rejects(
    () => client.mutateJson("PATCH", "/v1/control/../secret"),
    (err) =>
      err instanceof OrchestraClientError &&
      err.code === "orchestra_invalid_endpoint" &&
      err.status === 400,
  );
});

test("custom dpop.signProof attaches DPoP header and retries once on use_dpop_nonce", async () => {
  const calls = [];
  let attempt = 0;
  const client = createOrchestraClient({
    baseUrl: "https://orchestra.example",
    getAccessToken: () => "tok-dpop-1",
    dpop: {
      signProof(input) {
        calls.push(input);
        return `proof-${input.nonce ?? "initial"}`;
      },
    },
    fetchImpl: async (_url, init) => {
      attempt++;
      if (attempt === 1) {
        return new Response(JSON.stringify({ title: "use_dpop_nonce" }), {
          status: 401,
          headers: {
            "content-type": "application/problem+json",
            "www-authenticate": 'DPoP error="use_dpop_nonce"',
            "dpop-nonce": "nonce-42",
          },
        });
      }
      assert.equal(init.headers.authorization, "DPoP tok-dpop-1");
      assert.equal(init.headers.dpop, "proof-nonce-42");
      return new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    },
  });

  const res = await client.requestJson("GET", "/v1/control/overview?limit=5");
  assert.deepEqual(res.data, { ok: true });
  assert.equal(calls.length, 2);
  assert.equal(calls[0].url, "https://orchestra.example/v1/control/overview");
  assert.equal(calls[0].nonce, undefined);
  assert.equal(calls[1].nonce, "nonce-42");
});
