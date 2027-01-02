# Spoor Vertex Agent — Smart-load-orchestra Workload Pack

Canonical, JSON-Schema-validated Control-v1 configuration templates for `GroepOnline/spoor`'s native Go operator (`spoor-vertex-agent`) running on `bc-edge-1` (`linux/arm64`, zero load on `jan` / home LAN, never touching Utrecht Data OS).

## Entities
- `execution-profile.json` (`prf_01KF000000SP00R0PR0F000001`): `oci_arc_partial_pod` ARM64 profile (2000m CPU, 2 GiB RAM, 1200s timeout, `allowed_secret_refs: []`).
- `source.json` (`src_01KF000000SP00R0SRC0000001`): trusted operator workload source mapped to `GroepOnline/spoor` on `bc-edge-1`.
- `schedule-cycle.json` (`*/15 * * * *`, `Europe/Amsterdam`, `SKIP`): concurrent PR scan + Layer-1/Layer-2 self-healing + Evolve.
- `schedule-builder.json` (`0 7-21/2 * * *`, `Europe/Amsterdam`, `SKIP`): autonomous Linear `P-1GR-37` builder.
- `schedule-evolve.json` (`0 */6 * * *`, `Europe/Amsterdam`, `SKIP`): Continual Evolve v2 keep/discard scoring & Layer-1 rule promotion.
- `exclusive-lease-{cycle,build,evolve}.json`: singleton worker lease keys (`worker:spoor-vertex-agent:{cycle,build,evolve}`) matching `schemas/exclusive-lease.schema.json`.

## Live Activation (`https://orchestra.chefgroep.online`)
Set `SLO_CONTROL_URL` (or `CHEF_CONTROL_ENDPOINT`, defaults to `https://orchestra.chefgroep.online`) and a scoped bearer token (`SLO_API_TOKEN` or `CHEF_API_TOKEN` with `control:read`, `control:write`, `control:lease:worker`) in `~/sys/services/spoor-vertex-agent/.env` on `bc-edge-1`.
Without a token, `spoor-vertex-agent` probes Control-v1 health (`local_flock_auth_required`) and safely falls back to local `syscall.Flock`.
