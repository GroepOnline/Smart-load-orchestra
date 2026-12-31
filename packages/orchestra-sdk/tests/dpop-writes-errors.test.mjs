import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { describe, it } from "node:test";
import {
  computeAccessTokenHash,
  computeJwkThumbprint,
  createOAuthTokenProvider,
  createOrchestraClient,
  generateDPoPKeyPair,
  importDPoPPrivateKeyPem,
  ORCHESTRA_OPERATIONS,
  OrchestraClientError,
  signDPoPProof,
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

function decodeJwtParts(jwt) {
  const parts = jwt.split(".");
  assert.equal(parts.length, 3, "expected compact JWS");
  const decode = (b64u) => Buffer.from(b64u.replace(/-/g, "+").replace(/_/g, "/"), "base64");
  return {
    header: JSON.parse(decode(parts[0]).toString("utf8")),
    payload: JSON.parse(decode(parts[1]).toString("utf8")),
    signingInput: new TextEncoder().encode(`${parts[0]}.${parts[1]}`),
    signature: decode(parts[2]),
  };
}

async function verifyProofSignature(jwt) {
  const { header, payload, signingInput, signature } = decodeJwtParts(jwt);
  assert.equal(header.typ, "dpop+jwt");
  const importParams = header.alg === "ES256" ? { name: "ECDSA", namedCurve: "P-256" } : { name: "Ed25519" };
  const verifyParams = header.alg === "ES256" ? { name: "ECDSA", hash: "SHA-256" } : { name: "Ed25519" };
  const pubKey = await globalThis.crypto.subtle.importKey("jwk", header.jwk, importParams, false, ["verify"]);
  const valid = await globalThis.crypto.subtle.verify(verifyParams, pubKey, signature, signingInput);
  assert.equal(valid, true, `DPoP ${header.alg} signature must verify`);
  return { header, payload };
}

function readRequestBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on("data", (c) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

describe("@groeponline/orchestra-sdk DPoP, writes, and RFC 9457 errors", () => {
  it("signs and verifies ES256 and Ed25519 DPoP proofs and PKCS#8 PEM import", async () => {
    for (const alg of ["ES256", "EdDSA"]) {
      const kp = await generateDPoPKeyPair(alg);
      const pkcs8 = await globalThis.crypto.subtle.exportKey("pkcs8", kp.privateKey);
      const pem = `-----BEGIN PRIVATE KEY-----\n${Buffer.from(pkcs8).toString("base64")}\n-----END PRIVATE KEY-----\n`;
      const imported = await importDPoPPrivateKeyPem(pem);
      assert.equal(imported.algorithm, alg);
      assert.equal(await computeJwkThumbprint(imported.publicJwk), await computeJwkThumbprint(kp.publicJwk));

      const proof = await signDPoPProof({
        keyPair: imported,
        method: "post",
        url: "HTTPS://Orchestra.Example.Internal:443/v1/control/jobs?foo=bar#frag",
        accessToken: "bound-token-123",
        nonce: "nonce-xyz",
      });
      const { header, payload } = await verifyProofSignature(proof);
      assert.equal(header.alg, alg);
      assert.equal(payload.htm, "POST");
      assert.equal(payload.htu, "https://orchestra.example.internal/v1/control/jobs");
      assert.equal(payload.ath, await computeAccessTokenHash("bound-token-123"));
      assert.equal(payload.nonce, "nonce-xyz");
      assert.ok(typeof payload.jti === "string" && payload.jti.length >= 16);
    }
  });

  it("authenticates with OAuth 2.1 private_key_jwt + DPoP, retries use_dpop_nonce, and executes typed writes", async () => {
    const assertionKey = await generateDPoPKeyPair("ES256");
    const dpopKey = await generateDPoPKeyPair("EdDSA");
    const expectedJkt = await computeJwkThumbprint(dpopKey.publicJwk);
    let tokenCalls = 0;

    const tokenSrv = await startServer(async (req, res) => {
      tokenCalls += 1;
      const body = await readRequestBody(req);
      const form = new URLSearchParams(body);
      assert.equal(form.get("grant_type"), "client_credentials");
      assert.equal(form.get("client_id"), "svc-ts-client");
      assert.ok(form.get("client_assertion"), "expected private_key_jwt client_assertion");

      const dpopHdr = req.headers.dpop;
      assert.ok(typeof dpopHdr === "string");
      const { header, payload } = await verifyProofSignature(dpopHdr);
      assert.equal(await computeJwkThumbprint(header.jwk), expectedJkt);

      if (tokenCalls === 1) {
        res.writeHead(400, { "content-type": "application/json", "dpop-nonce": "as-nonce-1" });
        res.end(JSON.stringify({ error: "use_dpop_nonce" }));
        return;
      }
      assert.equal(payload.nonce, "as-nonce-1");
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ access_token: "dpop-tok-ts-1", token_type: "DPoP", expires_in: 300 }));
    });

    let apiChallenged = false;
    const seenWrites = [];
    const apiSrv = await startServer(async (req, res) => {
      assert.equal(req.headers.authorization, "DPoP dpop-tok-ts-1");
      const dpopHdr = req.headers.dpop;
      assert.ok(typeof dpopHdr === "string");
      const { payload } = await verifyProofSignature(dpopHdr);
      assert.equal(payload.ath, await computeAccessTokenHash("dpop-tok-ts-1"));

      if (!apiChallenged) {
        apiChallenged = true;
        res.writeHead(401, {
          "content-type": "application/problem+json",
          "www-authenticate": 'DPoP error="use_dpop_nonce", algs="ES256 EdDSA"',
          "dpop-nonce": "res-nonce-99",
        });
        res.end(JSON.stringify({ type: "about:blank", title: "Unauthorized", status: 401, code: "use_dpop_nonce" }));
        return;
      }

      assert.equal(payload.nonce, "res-nonce-99");
      const rawBody = await readRequestBody(req);
      seenWrites.push({
        method: req.method,
        url: req.url,
        idempotencyKey: req.headers["idempotency-key"],
        ifMatch: req.headers["if-match"],
        body: rawBody ? JSON.parse(rawBody) : undefined,
      });
      if (req.method === "DELETE") {
        res.writeHead(204);
        res.end();
        return;
      }
      res.writeHead(202, { "content-type": "application/json" });
      res.end(JSON.stringify({ id: "job_01J00000000000000000000000", state: "queued" }));
    });

    try {
      const tokenProvider = createOAuthTokenProvider({
        tokenUrl: `${tokenSrv.baseUrl}/oauth/token`,
        clientId: "svc-ts-client",
        privateKey: assertionKey,
        dpopKey,
      });
      const client = createOrchestraClient({
        baseUrl: apiSrv.baseUrl,
        getAccessToken: tokenProvider,
      });

      const created = await client.createJob({
        idempotencyKey: "idem-create-1",
        body: { tenant_id: "ten_1", pool_id: "pool_1" },
      });
      assert.equal(created.data.state, "queued");

      const canceled = await client.cancelJob(
        { id: "job_01J00000000000000000000000" },
        { idempotencyKey: "idem-cancel-1", ifMatch: '"rev-1"' },
      );
      assert.equal(canceled.data.id, "job_01J00000000000000000000000");

      const deleted = await client.deletePool({ id: "pool_1" }, { idempotencyKey: "idem-del-1", ifMatch: '"rev-2"' });
      assert.equal(deleted.data, undefined);

      assert.equal(tokenCalls, 2);
      assert.equal(seenWrites.length, 3);
      assert.equal(seenWrites[0].method, "POST");
      assert.equal(seenWrites[0].url, "/v1/control/jobs");
      assert.equal(seenWrites[0].idempotencyKey, "idem-create-1");
      assert.deepEqual(seenWrites[0].body, { tenant_id: "ten_1", pool_id: "pool_1" });
      assert.equal(seenWrites[1].url, "/v1/control/jobs/job_01J00000000000000000000000/cancel");
      assert.equal(seenWrites[1].ifMatch, '"rev-1"');
      assert.equal(seenWrites[2].method, "DELETE");
      assert.equal(seenWrites[2].url, "/v1/control/pools/pool_1");
    } finally {
      await apiSrv.close();
      await tokenSrv.close();
    }
  });

  it("preserves exact HTTP status, RFC 9457 Problem Details, and headers for 401, 403, 404, 409, and 429", async () => {
    const cases = [
      {
        status: 401,
        expectedCode: "orchestra_auth_failed",
        headers: { "www-authenticate": 'DPoP error="invalid_token", algs="ES256 EdDSA"' },
        problem: {
          type: "https://orchestra.example/problems/dpop-required",
          title: "Unauthorized",
          status: 401,
          detail: "DPoP proof required",
          code: "dpop_required",
        },
      },
      {
        status: 403,
        expectedCode: "orchestra_forbidden",
        headers: {},
        problem: {
          type: "https://orchestra.example/problems/forbidden",
          title: "Forbidden",
          status: 403,
          detail: "missing scope jobs:write",
          code: "insufficient_scope",
        },
      },
      {
        status: 404,
        expectedCode: "orchestra_not_found",
        headers: {},
        problem: {
          type: "https://orchestra.example/problems/not-found",
          title: "Not Found",
          status: 404,
          detail: "job not found",
          code: "not_found",
        },
      },
      {
        status: 409,
        expectedCode: "orchestra_conflict",
        headers: {},
        problem: {
          type: "https://orchestra.example/problems/conflict",
          title: "Conflict",
          status: 409,
          detail: "idempotency key reused with different payload",
          code: "ERR_IDEMPOTENCY_CONFLICT",
        },
      },
      {
        status: 429,
        expectedCode: "orchestra_rate_limited",
        headers: { "retry-after": "15" },
        problem: {
          type: "https://orchestra.example/problems/rate-limited",
          title: "Too Many Requests",
          status: 429,
          detail: "rate limit exceeded",
          code: "rate_limited",
        },
      },
    ];

    let activeCase = cases[0];
    const srv = await startServer((_req, res) => {
      res.writeHead(activeCase.status, {
        "content-type": "application/problem+json",
        ...activeCase.headers,
      });
      res.end(JSON.stringify(activeCase.problem));
    });

    try {
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: async () => "tok-err-check",
      });

      for (const tc of cases) {
        activeCase = tc;
        await assert.rejects(
          () => client.listPools(),
          (err) => {
            assert.ok(err instanceof OrchestraClientError);
            assert.equal(err.code, tc.expectedCode);
            assert.equal(err.status, tc.status);
            assert.equal(err.type, tc.problem.type);
            assert.equal(err.title, tc.problem.title);
            assert.equal(err.detail, tc.problem.detail);
            assert.equal(err.problemCode, tc.problem.code);
            if (tc.headers["www-authenticate"]) {
              assert.equal(err.wwwAuthenticate, tc.headers["www-authenticate"]);
            }
            if (tc.headers["retry-after"]) {
              assert.equal(err.retryAfter, tc.headers["retry-after"]);
            }
            return true;
          },
        );
      }
    } finally {
      await srv.close();
    }
  });

  it("exposes generated descriptors and typed client methods for every OpenAPI operation in contract-lock.json", () => {
    const lock = JSON.parse(readFileSync(new URL("../contract-lock.json", import.meta.url), "utf8"));
    const client = createOrchestraClient({
      baseUrl: "http://127.0.0.1:18080",
      getAccessToken: async () => "tok-check",
    });

    assert.equal(Object.keys(ORCHESTRA_OPERATIONS).length, lock.uniqueDocumentedOperations);
    for (const op of lock.sdkOperations) {
      assert.ok(ORCHESTRA_OPERATIONS[op.operationId], `missing descriptor for ${op.operationId}`);
      const fnName = op.operationId[0].toLowerCase() + op.operationId.slice(1);
      assert.equal(typeof client[fnName], "function", `missing client method ${fnName} for ${op.operationId}`);
    }
  });

  it("fails closed with orchestra_credential_unavailable when a DPoP token provider returns no proof", async () => {
    let requests = 0;
    const srv = await startServer((_req, res) => {
      requests++;
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ items: [] }));
    });

    try {
      const emptyProofProvider = Object.assign(async () => "tok-dpop-only", {
        getTokenType: () => "DPoP",
        signDPoPProof: async () => undefined,
      });
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: emptyProofProvider,
      });

      await assert.rejects(
        () => client.listPools(),
        (err) => {
          assert.ok(err instanceof OrchestraClientError);
          assert.equal(err.code, "orchestra_credential_unavailable");
          assert.equal(err.status, 503);
          return true;
        },
      );
      assert.equal(requests, 0);
    } finally {
      await srv.close();
    }
  });

  it("uppercases lowercase HTTP methods before calling tokenProvider.signDPoPProof", async () => {
    const seenMethods = [];
    const srv = await startServer((req, res) => {
      assert.equal(req.headers.authorization, "DPoP tok-dpop-case");
      assert.equal(req.headers.dpop, "proof.header.sig");
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ items: [] }));
    });

    try {
      const tokenProvider = Object.assign(async () => "tok-dpop-case", {
        getTokenType: () => "DPoP",
        signDPoPProof: async (method) => {
          seenMethods.push(method);
          return "proof.header.sig";
        },
      });
      const client = createOrchestraClient({
        baseUrl: srv.baseUrl,
        getAccessToken: tokenProvider,
      });

      const res = await client.requestJson("get", "/v1/control/pools");
      assert.deepEqual(res.data, { items: [] });
      assert.deepEqual(seenMethods, ["GET"]);
    } finally {
      await srv.close();
    }
  });
});
