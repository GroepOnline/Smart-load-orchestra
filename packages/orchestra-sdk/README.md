# `@groeponline/orchestra-sdk`

Typed TypeScript SDK for `GroepOnline/Smart-load-orchestra`, generated from `api/openapi/control-v1.yaml`, `api/openapi/node-v1.yaml`, and `api/openapi/telemetry-v1.yaml`.

## Usage with DPoP Authentication, Mutations, and Error Handling

```ts
import { createHash, generateKeyPairSync, randomUUID, sign } from "node:crypto";
import {
  createOrchestraClient,
  ORCHESTRA_PATHS,
  OrchestraClientError,
  type OrchestraDPoPProofInput,
} from "@groeponline/orchestra-sdk";

// Load or generate an ES256 (P-256) keypair for RFC 9449 DPoP proofs.
const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
const publicJwk = publicKey.export({ format: "jwk" });

function toBase64Url(input: Buffer | string): string {
  return Buffer.from(input).toString("base64url");
}

function signDPoPProof({ method, url, accessToken, nonce }: OrchestraDPoPProofInput): string {
  const header = {
    typ: "dpop+jwt",
    alg: "ES256",
    jwk: { kty: publicJwk.kty, crv: publicJwk.crv, x: publicJwk.x, y: publicJwk.y },
  };
  const payload: Record<string, unknown> = {
    jti: randomUUID(),
    htm: method,
    htu: url,
    iat: Math.floor(Date.now() / 1000),
    ath: createHash("sha256").update(accessToken).digest("base64url"),
  };
  if (nonce) {
    payload.nonce = nonce;
  }
  const signingInput = `${toBase64Url(JSON.stringify(header))}.${toBase64Url(JSON.stringify(payload))}`;
  const signature = sign("sha256", Buffer.from(signingInput), {
    key: privateKey,
    dsaEncoding: "ieee-p1363",
  });
  return `${signingInput}.${toBase64Url(signature)}`;
}

const client = createOrchestraClient({
  baseUrl: process.env.CHEF_CONTROL_ENDPOINT ?? "https://orchestra.example.internal",
  getAccessToken: async () => process.env.CHEF_AUTH_TOKEN ?? "",
  dpop: { signProof: signDPoPProof },
  timeoutMs: 8000,
  maxBytes: 1024 * 1024,
});

// Read endpoints
const overview = await client.getOverview();
const pools = await client.listPools();

// Write endpoints with automatic or explicit Idempotency-Key and path template validation
try {
  const created = await client.mutateJson<{ id: string }>("POST", ORCHESTRA_PATHS.CreateJob, {
    idempotencyKey: `create-job-${randomUUID()}`,
    body: {
      pool_id: "pool_default",
      profile_id: "prof_default",
      priority: 10,
    },
  });

  await client.mutateJson("POST", ORCHESTRA_PATHS.CancelJob, {
    pathParams: { id: created.data.id },
    body: { reason: "operator requested cancellation" },
  });
} catch (err) {
  if (err instanceof OrchestraClientError) {
    // Exact HTTP status, RFC 9457 Problem Details, and rate-limit/auth headers are preserved.
    console.error({
      status: err.status,
      code: err.code,
      problem: err.problem,
      retryAfter: err.retryAfter,
      wwwAuthenticate: err.wwwAuthenticate,
    });
  }
  throw err;
}
```
