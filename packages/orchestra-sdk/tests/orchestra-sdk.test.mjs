import assert from "node:assert/strict";
import { createServer } from "node:http";
import { describe, it } from "node:test";
import {
  createOrchestraClient,
  ORCHESTRA_PATHS,
  OrchestraClientError,
} from "../dist/index.js";

function startServer(handler) {
  const server = createServer(handler);
  return new Promise((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      resolve({
        baseUrl: `http://127.0.0.1:${server.address().port}`,
        close: () => new Promise((done) => server.close(done)),
      });
    });
  });
}

describe("@groeponline/orchestra-sdk", () => {
  it("calls generated control and telemetry paths with bearer auth", async () => {
    const token = "orch-token-secret-xyz";
    const seen = [];
    const srv = await startServer((req, res) => {
      seen.push({ url: req.url, auth: req.headers.authorization });
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ items: [{ id: "ok" }] }));
    });
    try {
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: async () => token,
      });
      await client.getOverview();
      await client.listPools();
      await client.listSystems();
      await client.listJobs();
      await client.listAttempts();
      await client.listILBInsights();
      await client.listSchedules();
      assert.deepEqual(
        seen.map((s) => s.url),
        [
          ORCHESTRA_PATHS.GetOverview,
          ORCHESTRA_PATHS.ListPool,
          ORCHESTRA_PATHS.ListSystem,
          ORCHESTRA_PATHS.ListJob,
          ORCHESTRA_PATHS.ListAttempts,
          ORCHESTRA_PATHS.ListILBInsights,
          ORCHESTRA_PATHS.ListSchedule,
        ],
      );
      assert.ok(seen.every((s) => s.auth === `Bearer ${token}`));
    } finally {
      await srv.close();
    }
  });

  it("enforces byte caps and redacts bearer tokens from errors", async () => {
    const secret = "orch-secret-leak-guard-777";
    const srv = await startServer((_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end("x".repeat(2048));
    });
    try {
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        maxBytes: 128,
        getAccessToken: async () => secret,
      });
      await assert.rejects(
        () => client.listPools(),
        (err) => err instanceof OrchestraClientError && err.code === "orchestra_response_too_large",
      );

      const leaking = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: async () => secret,
        fetchImpl: async () => {
          throw new Error(`transport failed with ${secret}`);
        },
      });
      await assert.rejects(
        () => leaking.listPools(),
        (err) =>
          err instanceof OrchestraClientError &&
          err.code === "orchestra_network_error" &&
          !err.message.includes(secret),
      );
    } finally {
      await srv.close();
    }
  });

  it("attaches DPoP headers and retries once on use_dpop_nonce challenge", async () => {
    const token = "dpop-bound-token-123";
    const signCalls = [];
    let reqCount = 0;
    let invalidateCount = 0;
    const srv = await startServer((req, res) => {
      reqCount++;
      assert.equal(req.headers.authorization, `DPoP ${token}`);
      if (reqCount === 1) {
        assert.equal(req.headers.dpop, "proof-nonce-none");
        res.writeHead(401, {
          "content-type": "application/problem+json",
          "www-authenticate": 'DPoP algs="ES256 EdDSA", error="use_dpop_nonce"',
          "dpop-nonce": "nonce-fresh-1",
        });
        res.end(
          JSON.stringify({
            type: "about:blank",
            title: "Unauthorized",
            status: 401,
            code: "use_dpop_nonce",
          }),
        );
        return;
      }
      assert.equal(req.headers.dpop, "proof-nonce-nonce-fresh-1");
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ items: [{ id: "pool_1" }] }));
    });
    try {
      const getAccessToken = Object.assign(async () => token, {
        invalidate: async () => {
          invalidateCount++;
        },
      });
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken,
        dpop: {
          signProof: (input) => {
            signCalls.push(input);
            return `proof-nonce-${input.nonce ?? "none"}`;
          },
        },
      });
      const result = await client.listPools();
      assert.deepEqual(result.data, { items: [{ id: "pool_1" }] });
      assert.equal(reqCount, 2);
      assert.equal(invalidateCount, 0);
      assert.equal(signCalls.length, 2);
      assert.equal(signCalls[0].method, "GET");
      assert.equal(signCalls[0].url, `${srv.baseUrl}${ORCHESTRA_PATHS.ListPool}`);
      assert.equal(signCalls[0].nonce, undefined);
      assert.equal(signCalls[1].nonce, "nonce-fresh-1");
    } finally {
      await srv.close();
    }
  });

  it("redacts both access token and DPoP proof from thrown errors", async () => {
    const token = "secret-dpop-token-abc";
    const proof = "secret-dpop-proof-jwt-xyz";
    const client = createOrchestraClient({
      baseUrl: "https://orchestra.example.test",
      getAccessToken: async () => token,
      dpop: { signProof: () => proof },
      fetchImpl: async () => {
        throw new Error(`network failed with ${token} and ${proof}`);
      },
    });
    await assert.rejects(
      () => client.listPools(),
      (err) =>
        err instanceof OrchestraClientError &&
        err.code === "orchestra_network_error" &&
        !err.message.includes(token) &&
        !err.message.includes(proof),
    );
  });

  it("preserves exact HTTP status, RFC 9457 Problem Details, WWW-Authenticate, and Retry-After", async () => {
    const cases = [
      {
        status: 401,
        expectedCode: "orchestra_auth_failed",
        headers: { "www-authenticate": 'DPoP algs="ES256 EdDSA", error="invalid_token"' },
        problem: {
          type: "about:blank",
          title: "Unauthorized",
          status: 401,
          detail: "auth: DPoP proof required for sender-constrained token",
          code: "dpop_required",
          instance: "/v1/control/pools",
        },
      },
      {
        status: 403,
        expectedCode: "orchestra_forbidden",
        headers: {},
        problem: {
          type: "about:blank",
          title: "Forbidden",
          status: 403,
          detail: "auth: token subject does not match request subject",
          code: "subject_mismatch",
        },
      },
      {
        status: 404,
        expectedCode: "orchestra_not_found",
        headers: {},
        problem: {
          type: "about:blank",
          title: "Not Found",
          status: 404,
          detail: "pool not found",
          code: "ERR_NOT_FOUND",
        },
      },
      {
        status: 409,
        expectedCode: "orchestra_conflict",
        headers: {},
        problem: {
          type: "about:blank",
          title: "Conflict",
          status: 409,
          detail: "fence mismatch",
          code: "ERR_FENCE_MISMATCH",
        },
      },
      {
        status: 429,
        expectedCode: "orchestra_rate_limited",
        headers: { "retry-after": "5" },
        problem: {
          type: "about:blank",
          title: "Too Many Requests",
          status: 429,
          detail: "rate limit exceeded",
          code: "ERR_RATE_LIMITED",
        },
      },
    ];

    for (const tc of cases) {
      const srv = await startServer((_req, res) => {
        res.writeHead(tc.status, {
          "content-type": "application/problem+json",
          ...tc.headers,
        });
        res.end(JSON.stringify(tc.problem));
      });
      try {
        const client = createOrchestraClient({
          baseUrl: srv.baseUrl,
          getAccessToken: async () => "tok-1",
        });
        await assert.rejects(
          () => client.listPools(),
          (err) => {
            assert.ok(err instanceof OrchestraClientError);
            assert.equal(err.status, tc.status);
            assert.equal(err.code, tc.expectedCode);
            assert.deepEqual(err.problem, tc.problem);
            if (tc.headers["www-authenticate"]) {
              assert.equal(err.wwwAuthenticate, tc.headers["www-authenticate"]);
            }
            if (tc.headers["retry-after"]) {
              assert.equal(err.retryAfter, tc.headers["retry-after"]);
            }
            return true;
          },
        );
      } finally {
        await srv.close();
      }
    }
  });

  it("supports mutateJson with Idempotency-Key and validates path templates", async () => {
    const seen = [];
    const srv = await startServer((req, res) => {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        seen.push({
          method: req.method,
          url: req.url,
          idempotencyKey: req.headers["idempotency-key"],
          body: Buffer.concat(chunks).toString("utf8"),
        });
        if (req.method === "DELETE") {
          res.writeHead(204);
          res.end();
          return;
        }
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      });
    });
    try {
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: async () => "tok-write",
      });

      // Auto-generated Idempotency-Key on POST
      await client.mutateJson("POST", ORCHESTRA_PATHS.CreateJob, {
        body: { pool_id: "pool_1" },
      });
      assert.equal(seen[0].method, "POST");
      assert.equal(seen[0].url, ORCHESTRA_PATHS.CreateJob);
      assert.ok(typeof seen[0].idempotencyKey === "string" && seen[0].idempotencyKey.length >= 16);
      assert.equal(seen[0].body, JSON.stringify({ pool_id: "pool_1" }));

      // Explicit Idempotency-Key + pathParams substitution on PUT/DELETE/PATCH
      await client.mutateJson("POST", ORCHESTRA_PATHS.CancelJob, {
        pathParams: { id: "job_01" },
        idempotencyKey: "explicit-idem-key-1",
        body: { reason: "test" },
      });
      assert.equal(seen[1].url, "/v1/control/jobs/job_01/cancel");
      assert.equal(seen[1].idempotencyKey, "explicit-idem-key-1");

      const delRes = await client.mutateJson("DELETE", ORCHESTRA_PATHS.DeleteJob, {
        pathParams: { id: "job_01" },
      });
      assert.equal(delRes.data, undefined);
      assert.equal(seen[2].method, "DELETE");
      assert.equal(seen[2].url, "/v1/control/jobs/job_01");

      // Rejects unresolved path templates and non-mutation methods
      await assert.rejects(
        () => client.mutateJson("POST", ORCHESTRA_PATHS.CancelJob),
        (err) => err instanceof OrchestraClientError && err.status === 400,
      );
      await assert.rejects(
        () => client.mutateJson("GET", ORCHESTRA_PATHS.ListJob),
        (err) => err instanceof OrchestraClientError && err.status === 400,
      );
    } finally {
      await srv.close();
    }
  });
});
