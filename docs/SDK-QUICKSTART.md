# Smart-load-orchestra SDK & DPoP Quickstart

This guide shows how external Go services, TypeScript/Node.js applications, and `chef-runner`/`chef-cli` operators authenticate against DPoP-enforcing Orchestra clusters using OAuth 2.1 (`private_key_jwt` or `client_credentials`) and RFC 9449 DPoP.

## Go SDK (`pkg/auth` + `pkg/sdk`)

Import `github.com/GroepOnline/Smart-load-orchestra/pkg/auth` and `github.com/GroepOnline/Smart-load-orchestra/pkg/sdk`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

func main() {
	ctx := context.Background()

	assertionPEM, err := os.ReadFile("/etc/orchestra/client-assertion.pem")
	if err != nil {
		log.Fatal(err)
	}
	dpopPEM, err := os.ReadFile("/etc/orchestra/dpop-signing.pem")
	if err != nil {
		log.Fatal(err)
	}

	ts, err := auth.NewOAuthTokenSource(auth.OAuthTokenSourceConfig{
		TokenURL:      "https://auth.example.internal/oauth/token",
		ClientID:      "svc-ci-dispatcher",
		PrivateKeyPEM: assertionPEM,
		DPoPKeyPEM:    dpopPEM,
		Resource:      "https://orchestra.example.internal",
		Scope:         "jobs:write pools:read",
		Component:     "ci-dispatcher",
		Version:       "1.0.0",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctrl, err := sdk.NewControlClient(sdk.Config{
		ServerURL:   "https://orchestra.example.internal",
		Component:   "ci-dispatcher",
		Version:     "1.0.0",
		TokenSource: ts,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Typed write call: automatically attaches Authorization: DPoP + DPoP proof
	// and retries once on DPoP-Nonce challenges or HTTP 401 token refresh.
	resp, err := ctrl.CreateJobWithResponse(
		ctx,
		&control.CreateJobParams{IdempotencyKey: "deploy-2026-12-29-001"},
		control.CreateJobJSONRequestBody{
			TenantId: "ten_01J00000000000000000000000",
		},
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("CreateJob status=%d\n", resp.StatusCode())
}
```

You can also load credentials directly from environment variables (`CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CLIENT_ID`, `CHEF_AUTH_PRIVATE_KEY_FILE`, `CHEF_AUTH_DPOP_KEY_FILE`) via `auth.NewTokenSourceFromEnv`.

## TypeScript SDK (`@groeponline/orchestra-sdk`)

See [`packages/orchestra-sdk/README.md`](../packages/orchestra-sdk/README.md) for the full API reference. Minimal OAuth 2.1 + DPoP + write example (Node.js >= 22, zero third-party runtime dependencies):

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
});

const client = createOrchestraClient({
  baseUrl: "https://orchestra.example.internal",
  getAccessToken: tokenProvider,
});

try {
  const created = await client.createJob({
    idempotencyKey: "deploy-2026-12-29-001",
    body: { tenant_id: "ten_01J00000000000000000000000" },
  });
  console.log(created.data);
} catch (err) {
  if (err instanceof OrchestraClientError) {
    console.error(err.status, err.problemCode, err.detail, err.retryAfter);
  }
  throw err;
}
```

## CLI & Runner DPoP Configuration

- **`chef-runner`**: configure OAuth 2.1 + DPoP (`CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CLIENT_ID`, `CHEF_AUTH_METHOD=private_key_jwt`, `CHEF_AUTH_PRIVATE_KEY_FILE`, and `CHEF_AUTH_DPOP_KEY_FILE`) alongside `CHEF_RUNNER_*` variables in `/etc/chef-runner/chef-runner.env` (see `configs/systemd/chef-runner.env.example`). `configs/systemd/chef-runner.service` launches `/usr/local/bin/chef-runner --daemon --derive-job-command` directly and reads all `CHEF_RUNNER_*` and `CHEF_AUTH_*` variables natively from the process environment without `CHEF_RUNNER_TOKEN_FILE`. To bootstrap a new host without manual capacity math, run `chef-runner --enroll --wait --poll-interval 2s --wait-timeout 10m --write-env-file /etc/chef-runner/chef-runner.env`.
- **`chef-cli` (interactive login)**: `chef-cli login` and `chef-cli login --device` automatically generate and store a per-session ES256 DPoP key pair with zero extra flags. Pass `--dpop-key-file /path/to/dpop-signing.pem` (or set `CHEF_AUTH_DPOP_KEY_FILE`) to bind to an existing PEM key, or pass `--no-dpop` for legacy Bearer-only issuers.
- **`chef-cli` (M2M env vars)**: set `CHEF_AUTH_TOKEN_URL`, `CHEF_AUTH_CLIENT_ID`, `CHEF_AUTH_PRIVATE_KEY_FILE`, and `CHEF_AUTH_DPOP_KEY_FILE` (run `chef-cli help` for the complete environment list).

## MCP (Remote `/mcp` & Local `chef-cli mcp`)

Smart-load-orchestra exposes MCP `2025-06-18` over both remote Streamable HTTP and local stdio:

- **Remote `/mcp` (browser & HTTP MCP clients)**: mounted on `chef-server` whenever `--planes` includes `control`, with RFC 9728 discovery at `GET /.well-known/oauth-protected-resource/mcp`, OAuth 2.1 + DPoP authentication, fail-closed cookie rejection, and fail-closed browser CORS configured via `mcp.cors.allowed_origins` in `configs/control-plane.json` or `CHEF_MCP_CORS_ALLOWED_ORIGINS`.
- **Local `chef-cli mcp` (IDEs & local agents)**: runs a stdio MCP server using `CHEF_CONTROL_ENDPOINT`, optional `CHEF_TELEMETRY_ENDPOINT`, and your existing `chef-cli` credentials (`chef-cli login` or M2M env vars):

  ```bash
  chef-cli mcp --doctor --endpoint https://orchestra.example.internal
  chef-cli mcp --print-config --read-only --endpoint https://orchestra.example.internal
  ```

See [`docs/MCP-QUICKSTART.md`](MCP-QUICKSTART.md) for the complete remote `/mcp` CORS/DPoP walkthrough, copy-paste `mcpServers` JSON snippets, and verified flag/environment tables.

