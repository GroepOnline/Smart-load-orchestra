# `@groeponline/orchestra-sdk`

Zero-dependency TypeScript SDK for `GroepOnline/Smart-load-orchestra`, generated from `api/openapi/control-v1.yaml`, `api/openapi/node-v1.yaml`, and `api/openapi/telemetry-v1.yaml` for Node.js >= 22.

## Features

- **OAuth 2.1 + RFC 9449 DPoP**: Built-in Web Crypto ES256 (P-256) and Ed25519 DPoP proof signing (`htm`, `htu`, `ath`, `nonce`), `private_key_jwt` and `client_credentials` token acquisition, automatic `use_dpop_nonce` retry, and single-flight token caching.
- **Full OpenAPI Coverage**: Typed read and write methods for every documented Control, Node, and Telemetry plane operation with path parameter interpolation and `Idempotency-Key` / `If-Match` / `If-None-Match` support.
- **RFC 9457 Error Fidelity**: `OrchestraClientError` preserves exact HTTP status codes (`401`, `403`, `404`, `409`, `429`, etc.), Problem Details (`type`, `title`, `detail`, `problemCode`, `problem`), and `WWW-Authenticate` / `Retry-After` headers while redacting tokens, client secrets, and DPoP proofs.

## Quickstart: OAuth 2.1 (`private_key_jwt`) + DPoP + Typed Writes

```ts
import { readFileSync } from "node:fs";
import {
  OrchestraClientError,
  createOAuthTokenProvider,
  createOrchestraClient,
} from "@groeponline/orchestra-sdk";

const tokenProvider = createOAuthTokenProvider({
  tokenUrl: "https://auth.example.internal/oauth/token",
  clientId: "svc-ci-dispatcher",
  privateKeyPem: readFileSync("/etc/orchestra/client-assertion.pem", "utf8"),
  dpopKeyPem: readFileSync("/etc/orchestra/dpop-signing.pem", "utf8"),
  resource: "https://orchestra.example.internal",
  scope: "jobs:write pools:read",
});

const client = createOrchestraClient({
  baseUrl: "https://orchestra.example.internal",
  getAccessToken: tokenProvider,
  timeoutMs: 8000,
});

// Read calls
const overview = await client.getOverview();
const pools = await client.listPools();

// Typed write call with Idempotency-Key
try {
  const created = await client.createJob({
    idempotencyKey: "deploy-2026-12-29-001",
    body: {
      tenant_id: "ten_01J00000000000000000000000",
      pool_id: "pool_01J00000000000000000000000",
      class: "ci",
    },
  });
  console.log("Created job:", created.data);
} catch (err) {
  if (err instanceof OrchestraClientError) {
    if (err.status === 409) {
      console.error("Conflict:", err.problemCode, err.detail);
    } else if (err.status === 429) {
      console.error("Rate limited; retry after:", err.retryAfter);
    } else if (err.status === 401) {
      console.error("Auth failed:", err.problemCode, err.wwwAuthenticate);
    }
  }
  throw err;
}
```

## Bearer Token Fallback (Non-DPoP Clusters)

```ts
import { createOrchestraClient } from "@groeponline/orchestra-sdk";

const client = createOrchestraClient({
  baseUrl: "https://orchestra.example.internal",
  getAccessToken: async () => process.env.CHEF_AUTH_TOKEN ?? "",
});

const schedules = await client.listSchedules();
```

## Release Versioning

`@groeponline/orchestra-sdk` uses **release-coupled versioning**: the checked-in `package.json` and `package-lock.json` remain at `0.1.0` in Git, while `.github/workflows/release-sdks.yml` stages an isolated copy stamped with the exact admitted GitHub release SemVer (`vX.Y.Z` → `X.Y.Z` on `latest`; `vX.Y.Z-mN` → `X.Y.Z-mN` on `milestone`), verifies the packed tarball version and SHA-512/SHA-1 digests, and fails closed if an existing registry package has a different digest.

## Codegen Verification

```bash
go run ./tools/cmd/gen-orchestra-ts-sdk -check
npm test
```
