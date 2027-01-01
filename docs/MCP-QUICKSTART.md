# Smart-load-orchestra MCP Quickstart

Smart-load-orchestra supports two MCP `2025-06-18` transports backed by the same tool registry, safety annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`), and scope enforcement:

1. **Remote Streamable HTTP (`POST /mcp`)** mounted on `chef-server` when `--planes` includes `control`, protected by OAuth 2.1 + RFC 9449 DPoP and fail-closed browser CORS.
2. **Local stdio (`chef-cli mcp`)** for IDEs, desktop agents, and local operator workflows using existing `chef-cli` credentials.

---

## 1. Remote `/mcp` (OAuth 2.1 + DPoP + Browser CORS)

### Discovery (RFC 9728 Protected Resource Metadata)

When the Control Plane is active, `chef-server` publishes RFC 9728 Protected Resource Metadata at:

```text
GET /.well-known/oauth-protected-resource/mcp
```

This endpoint accepts `GET`, `HEAD`, and `OPTIONS` (HTTP `204`) with public CORS (`Access-Control-Allow-Origin: *`) and returns the canonical `/mcp` resource URL, `authorization_servers`, `bearer_methods_supported` (`["header"]`), `dpop_signing_alg_values_supported` (`["ES256", "EdDSA"]`), and `scopes_supported`.

### Authentication & Fail-Closed Security

- **DPoP-bound tokens (recommended)**: send `Authorization: DPoP <access-token>` together with a per-request `DPoP: <proof-jwt>` header bound to `POST <public-base-url>/mcp`.
- **Unbound Bearer tokens**: send `Authorization: Bearer <access-token>` (only accepted when the token has no `cnf.jkt` confirmation claim; DPoP-bound tokens presented as `Bearer` fail closed with HTTP `401`).
- **No browser cookies**: any request to `/mcp` containing a `Cookie` header is rejected fail-closed with HTTP `403` (`browser_cookies_rejected`). `Access-Control-Allow-Credentials` is never emitted.

### Configure the Browser CORS Allowlist

Cross-origin browser access to `/mcp` is **disabled by default** (`allowed_origins: []`).

Configure trusted browser origins (for example, MCP Inspector or an internal web client) in **Class C config** (`configs/control-plane.json`):

```json
{
  "mcp": {
    "cors": {
      "allowed_origins": [
        "https://inspector.example.com",
        "http://localhost:6274"
      ],
      "max_age_seconds": 600
    }
  }
}
```

Or override the allowlist per deployment via the optional environment variable (see `.env.example`):

```bash
CHEF_MCP_CORS_ALLOWED_ORIGINS="https://inspector.example.com,http://localhost:6274"
```

Origin validation rules (enforced fail-closed at startup):

- Only exact `scheme://host[:port]` `http` or `https` origins are accepted (normalized to lowercase scheme and host).
- Paths (including trailing `/`), queries, fragments, userinfo, and partial wildcards (`https://*.example.com`) are rejected.
- Wildcard `*` is rejected by default so untrusted origins cannot probe `/mcp`.
- Unlisted origins receive HTTP `403` (`cors_origin_forbidden`) on `OPTIONS /mcp` with no `Access-Control-Allow-Origin` header.

### Preflight & Exposed Headers

For allowlisted origins:

- `OPTIONS /mcp` returns HTTP `204 No Content` with:
  - `Access-Control-Allow-Origin: <matched-origin>`
  - `Access-Control-Allow-Methods: POST, OPTIONS`
  - `Access-Control-Allow-Headers: Accept, Authorization, Content-Type, DPoP, MCP-Protocol-Version, Mcp-Session-Id`
  - `Access-Control-Max-Age: <max_age_seconds>`
  - `Vary: Origin, Access-Control-Request-Method, Access-Control-Request-Headers`
- All `/mcp` responses (including `200`, `202`, `401`, `403`, `405`, `429`, and `503`) include:
  - `Access-Control-Allow-Origin: <matched-origin>`
  - `Vary: Origin`
  - `Access-Control-Expose-Headers: WWW-Authenticate, DPoP-Nonce, Mcp-Session-Id, Retry-After`

Verify preflight and challenge headers with `curl`:

```bash
# 1. Verify RFC 9728 metadata discovery
curl -fsS https://orchestra.example.internal/.well-known/oauth-protected-resource/mcp

# 2. Verify OPTIONS /mcp preflight from an allowlisted origin (expect HTTP 204)
curl -i -X OPTIONS \
  -H "Origin: http://localhost:6274" \
  -H "Access-Control-Request-Method: POST" \
  -H "Access-Control-Request-Headers: Authorization, Content-Type, DPoP, MCP-Protocol-Version" \
  https://orchestra.example.internal/mcp

# 3. Verify unauthenticated challenge exposes WWW-Authenticate and Retry-After (expect HTTP 401)
curl -i -X POST \
  -H "Origin: http://localhost:6274" \
  -H "Content-Type: application/json" \
  -d '{"jsonrpc":"2.0","id":1,"method":"ping"}' \
  https://orchestra.example.internal/mcp
```

---

## 2. Local `chef-cli mcp` Stdio Server

`chef-cli mcp` runs a local newline-delimited JSON-RPC 2.0 MCP server over stdin/stdout backed by `chef-cli`'s normal credential chain.

### Authenticate First

Choose one authentication method:

- **Interactive operator session with automatic RFC 9728 discovery (recommended for local workstations)**:
  ```bash
  chef-cli login --endpoint https://orchestra.example.internal
  # Optional split-plane telemetry URL and explicit context name:
  chef-cli login --endpoint https://orchestra.example.internal \
    --telemetry-endpoint https://telemetry.example.internal \
    --context staging
  ```
  `chef-cli login --endpoint` fetches `/.well-known/oauth-protected-resource`, discovers the OAuth issuer and resource audience (unless overridden via `--issuer`/`--resource`), automatically generates and stores a per-session ES256 DPoP key pair in the OS keychain (or configured file credential store), and saves a non-secret named profile in `contexts.json` (`0600`) so subsequent commands (`whoami`, `overview`, `doctor`, `mcp`) work without exporting `CHEF_CONTROL_ENDPOINT`.
  Manage saved profiles with `chef-cli context {list,current,use,set,delete}` (supports `--json`), or override per invocation via `chef-cli --context <name> ...` or `CHEF_CONTEXT=<name>`.
- **Machine-to-machine OAuth 2.1 + DPoP environment variables**:
  ```bash
  export CHEF_CONTROL_ENDPOINT=https://orchestra.example.internal
  export CHEF_AUTH_TOKEN_URL=https://auth.example.internal/oauth/token
  export CHEF_AUTH_CLIENT_ID=svc-mcp-operator
  export CHEF_AUTH_PRIVATE_KEY_FILE=/etc/orchestra/client-assertion.pem
  export CHEF_AUTH_DPOP_KEY_FILE=/etc/orchestra/dpop-signing.pem
  ```
- **External credential helper or static bearer fallback**: set `CHEF_AUTH_CREDENTIAL_HELPER` (explicit absolute path to a JSON credential helper) or `CHEF_AUTH_TOKEN` when `CHEF_AUTH_TOKEN_URL` and `CHEF_AUTH_CREDENTIAL_HELPER` are unset.

### Run Preflight Diagnostics (`chef-cli doctor` / `chef-cli mcp --doctor`)

Verify the active cluster context, RFC 9728 metadata discovery, stored credentials, `/v1/control/whoami`, and Telemetry Plane `/v1/telemetry/overview` at the top level:

```bash
chef-cli doctor
chef-cli doctor --json
```

Or run the MCP-specific preflight check before connecting an IDE or agent host:

```bash
chef-cli mcp --doctor
# Or with explicit endpoint overrides:
chef-cli mcp --doctor --endpoint https://orchestra.example.internal
```

For split-plane deployments where Telemetry runs on a separate URL:

```bash
chef-cli mcp --doctor \
  --endpoint https://orchestra.example.internal \
  --telemetry-endpoint https://telemetry.example.internal
```

`--doctor` prints a JSON diagnostic report to stdout and exits `0` only when all checks pass.

### Copy-Paste MCP Host Configuration (`mcpServers`)

Generate a host configuration snippet directly from the CLI (never embeds secrets):

```bash
chef-cli mcp --print-config --read-only --endpoint https://orchestra.example.internal
```

#### Read-only triage configuration (recommended default)

```json
{
  "mcpServers": {
    "smart-load-orchestra": {
      "command": "chef-cli",
      "args": [
        "mcp",
        "--read-only"
      ],
      "env": {
        "CHEF_CONTROL_ENDPOINT": "https://orchestra.example.internal"
      }
    }
  }
}
```

#### Read-write + split-plane telemetry configuration

Omit `--read-only` only when you intentionally authorize mutating control-plane tools (such as `cancel_job`, `drain_system`, `resume_system`, `approve_registration`, or `replay_dlq`):

```json
{
  "mcpServers": {
    "smart-load-orchestra": {
      "command": "chef-cli",
      "args": [
        "mcp"
      ],
      "env": {
        "CHEF_CONTROL_ENDPOINT": "https://orchestra.example.internal",
        "CHEF_TELEMETRY_ENDPOINT": "https://telemetry.example.internal"
      }
    }
  }
}
```

---

## 3. Verified `chef-cli mcp` Flags & Environment Variables

### CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--endpoint` | `""` | Control Plane base URL (overrides `CHEF_CONTROL_ENDPOINT`). |
| `--telemetry-endpoint` | `""` | Telemetry Plane base URL (overrides `CHEF_TELEMETRY_ENDPOINT`; falls back to control endpoint). |
| `--read-only` | `false` | Expose only read-only MCP tools in `tools/list` and reject mutating/approval `tools/call` requests with `code: "read_only_mode"`. |
| `--doctor` | `false` | Verify endpoints, credentials, `/v1/control/whoami`, and telemetry reachability, print JSON report, and exit. Cannot be combined with `--print-config`. |
| `--print-config` | `false` | Print an `mcpServers` JSON snippet without secrets and exit. Cannot be combined with `--doctor`. |

### Environment Variables

| Variable | Applies to | Description |
| --- | --- | --- |
| `CHEF_CONFIG_FILE` | `chef-cli` | Optional path to `contexts.json` (defaults to `<UserConfigDir>/chef-cli/contexts.json`). |
| `CHEF_CONTEXT` | `chef-cli` | Per-command named context override without mutating `current_context` on disk. |
| `CHEF_CONTROL_ENDPOINT` | `chef-cli mcp` | Default Control Plane base URL (`--endpoint` wins; overrides active context). |
| `CHEF_TELEMETRY_ENDPOINT` | `chef-cli mcp` | Default Telemetry Plane base URL (`--telemetry-endpoint` wins; falls back to control endpoint). |
| `CHEF_AUTH_TOKEN_URL` | `chef-cli mcp` | Optional OAuth `POST /oauth/token` endpoint (`private_key_jwt` or `client_credentials`). |
| `CHEF_AUTH_CLIENT_ID` | `chef-cli mcp` | OAuth client ID for `CHEF_AUTH_TOKEN_URL` M2M authentication. |
| `CHEF_AUTH_PRIVATE_KEY_FILE` | `chef-cli mcp` | Path to PEM private key for `private_key_jwt` client assertions. |
| `CHEF_AUTH_DPOP_KEY_FILE` | `chef-cli mcp` | Path to PEM signing key for RFC 9449 DPoP proofs. |
| `CHEF_AUTH_CREDENTIAL_HELPER` | `chef-cli mcp` | Explicit absolute path to an external JSON credential helper binary. |
| `CHEF_AUTH_TOKEN` | `chef-cli mcp` | Static bearer token fallback when `CHEF_AUTH_TOKEN_URL` and `CHEF_AUTH_CREDENTIAL_HELPER` are unset; never printed. |
| `CHEF_AUTH_ISSUER` | `chef-cli login` | OAuth 2.1 issuer for interactive login/logout. |
| `CHEF_AUTH_CREDENTIAL_STORE` | `chef-cli login` | Interactive credential store backend: `auto`, `keychain`, or `file`. |
| `CHEF_MCP_CORS_ALLOWED_ORIGINS` | `chef-server` | Comma-separated exact `scheme://host[:port]` browser origins allowed on `/mcp` (overrides `mcp.cors.allowed_origins` in `configs/control-plane.json`). |
