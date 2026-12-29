# `@groeponline/orchestra-sdk`

Typed TypeScript SDK for `GroepOnline/Smart-load-orchestra`, generated from `api/openapi/control-v1.yaml`, `api/openapi/node-v1.yaml`, and `api/openapi/telemetry-v1.yaml`.

## Usage

```ts
import { createOrchestraClient } from "@groeponline/orchestra-sdk";

const client = createOrchestraClient({
  baseUrl: "https://orchestra.example.internal",
  getAccessToken: async () => fetchToken(),
  timeoutMs: 8000,
  maxBytes: 1024 * 1024,
});

const overview = await client.getOverview();
const pools = await client.listPools();
const schedules = await client.listSchedules();
```
