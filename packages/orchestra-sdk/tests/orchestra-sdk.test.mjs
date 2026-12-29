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
});
