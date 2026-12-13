# Server planes

Unset CHEF_LISTEN_ADDR for the parsing matrix below. The server validates the selected planes and exits when no listener is configured. Test live module mounting, audience separation and unavailable modules with `CGO_ENABLED=1 go test -race -count=1 ./cmd/chef-server`.

## Sub-features

- `default-planes` — no flag → `control,node,telemetry`, exit 0.
- `subset-selection` — any non-empty subset of the three planes, any order, exit 0.
- `single-dash-and-equals` — `-planes=x` and `--planes x` and `--planes=x` all parse (Go flag package).
- `last-flag-wins` — repeated `--planes` keeps only the last value.
- `reject-unknown` — any value outside the three names → `unknown plane "<v>"`, exit 1.
- `reject-duplicate` — repeated plane in one list → `duplicate plane "<v>"`, exit 1.
- `reject-empty-element` — `--planes=`, `--planes control,,node` → `unknown plane ""`, exit 1.
- `reject-trailing-args` — positional args after flags → `unexpected arguments: [...]`, exit 1.
