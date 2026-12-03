# M0-verificatie (historisch)

> M0 is de historische engineering-baseline. Actuele milestone-acceptatie gebruikt `docs/MILESTONE-VERIFICATION.md` en op dit moment profiel `m3`; gebruik deze M0-pagina niet als bewijs dat latere milestones of cutover gereed zijn.

Broncontrole: 2026-11-24 UTC. Exacte moduleversies en hashes staan in `go.mod` en `go.sum`. Gebruik Go 1.27.4, de pin van `golangci-lint` in GNUmakefile en de Valkey-multiarch-digest in de cluster-smoke. Het rapport maakt onderscheid tussen geïnspecteerde upstreamdocumentatie en daadwerkelijk uitgevoerde gates.

| Item | Upstreambewijs |
| --- | --- |
| Go 1.27.4, JSON v2, stdlib uuid | [Go releases](https://go.dev/dl/), [Go 1.27 release notes](https://go.dev/doc/go1.27#library). ULID blijft het domein-ID; UUID wordt hier niet geïntroduceerd. |
| OpenAPI 3.1.2 / strict server | [OpenAPI specificatie](https://spec.openapis.org/oas/v3.1.2.html) en [oapi-codegen v2.8.1](https://github.com/oapi-codegen/oapi-codegen/tree/v2.8.1). |
| Store | [Valkey](https://valkey.io/download/) 9.0 minimum, 9.1 doel; M0 rooktest met 9.1.4. [Redis WAITAOF](https://redis.io/docs/latest/commands/waitaof/) sinds 7.2; 8.2 is fallback. [Redis lifecycle](https://redis.io/docs/latest/operate/rs/installing-upgrading/product-lifecycle/) noemt 1 december 2026 voor de genoemde 8.0 STS-reeks. |
| Notary/DCT | [Docker Content Trust](https://docs.docker.com/engine/security/trust/) wordt uitgefaseerd; geen nieuwe DCT-afhankelijkheid. |
| AWS S3 | [Multipart grenzen](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html): 10.000 parts, 5 MiB minimum behalve laatste part. |
| Cloudflare R2 | [Platformlimieten](https://developers.cloudflare.com/r2/platform/limits/): 10.000 parts, 5 MiB minimum behalve laatste part; R2-specifieke grenzen zijn geen Go-constanten. |
| MinIO | [Productgrenzen](https://docs.min.io/community/minio-object-store/operations/concepts/thresholds.html): documenteert 10.000 parts en 5 MiB ondergrens (uitzondering voor laatste part). Controleer implementatievariant bij rollout. |
| Backblaze B2 | [Native large-file API](https://www.backblaze.com/docs/cloud-storage-create-large-files-with-the-native-api): 10.000 delen, 5 MB decimaal (niet 5 MiB), behalve laatste deel. Gebruik naast deze bron de S3-compatible API-limieten bij een rollout via die API; ga niet uit van numerieke gelijkheid met de native API. |

`golangci-lint` [v2.15.0](https://github.com/golangci/golangci-lint/releases/tag/v2.15.0) gebruikt een vastgepinde binary met checksum omdat [upstream go tool niet aanraadt](https://golangci-lint.run/docs/welcome/install/local/#install-from-sources). [Vacuum v0.41.0](https://github.com/daveshanley/vacuum/releases/tag/v0.41.0), [Revive v1.17.1](https://github.com/mgechev/revive/releases/tag/v1.17.1), codegen v2.8.1 en [govulncheck v1.9.0](https://pkg.go.dev/golang.org/x/vuln@v1.9.0/cmd/govulncheck) zijn gepinde Go-tools. De gegenereerde server gebruikt [oapi-codegen/runtime v1.9.0](https://github.com/oapi-codegen/runtime/tree/v1.9.0).

De M0-baseline gebruikt [jwx/v4 v4.6.0](https://pkg.go.dev/github.com/lestrrat-go/jwx/v4@v4.6.0), [go-redis/v9 v9.23.0](https://pkg.go.dev/github.com/redis/go-redis/v9@v9.23.0), [S3 v1.114.0](https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/service/s3@v1.114.0), [Standard Webhooks v0.0.1](https://pkg.go.dev/github.com/standard-webhooks/standard-webhooks/libraries@v0.0.1), [jsonschema/v6 v6.0.3](https://pkg.go.dev/github.com/santhosh-tekuri/jsonschema/v6@v6.0.3), [coder/websocket v1.8.15](https://pkg.go.dev/github.com/coder/websocket@v1.8.15) en [Testcontainers v0.45.0](https://pkg.go.dev/github.com/testcontainers/testcontainers-go@v0.45.0) al direct. De nog niet in productiecode gebruikte mijlpaalbibliotheken [moby/moby/client v0.6.3](https://pkg.go.dev/github.com/moby/moby/client@v0.6.3), [cgroups/v3 v3.1.3](https://pkg.go.dev/github.com/containerd/cgroups/v3@v3.1.3), [actions/scaleset v0.5.0](https://pkg.go.dev/github.com/actions/scaleset@v0.5.0) en [jwt/v5 v5.3.1](https://pkg.go.dev/github.com/golang-jwt/jwt/v5@v5.3.1) worden uitsluitend via `tools/futuredeps` gepind: de `tools`-buildtag houdt ze buiten elke binary terwijl `go mod tidy` ze wel als bewuste directe eisen behoudt.

## Lokaal uitgevoerd (Linux amd64, 2026-11-24 UTC)

| Check | Resultaat |
| --- | --- |
| `go version`, `go list -m -u all`, `make build` | Go 1.27.4; modulelijst opgevraagd; vier commandopakketten gebouwd met CGO uit. |
| `verify-openapi` | Drie Vacuum-scores van 100/100, geen gewijzigde of ongetrackte gegenereerde bestanden na hergeneratie. |
| `verify-lint` | Golangci-lint: `0 issues.` met en zonder integration-tag; Revive exit 0. |
| `verify-unit-pbt-cov` | Race-tests inclusief AST- en bootstrapchecks geslaagd. `internal/domain` 100%; Control 83,9%, Node 84,2%, Telemetry 83,2%. Alle pakketten met statements halen hun drempel. |
| `verify-cluster` | Drie Valkey-nodes; PING geslaagd en cross-slot-request geweigerd met `CROSSSLOT`. |
| `verify-security` | `No vulnerabilities found.` |
| `wc -c AGENTS.md` | 7.827 bytes, onder de grens van 12.288. |

Dit is lokaal bewijs, geen GitHub CI-bewijs. De native amd64- en arm64-jobs en de aggregate `verify` moeten op dezelfde PR-head nog aantoonbaar slagen.

## Herhalen

```sh
go version
go list -m -u all
make build
VERIFY_PROFILE=m0 make verify
wc -c AGENTS.md
```

Bewaar de output in de PR en voeg de twee CI-runs op dezelfde head toe. De volledige vijf-ACL-suite, Redis-fallback en transportconformance horen bij vervolgwerk.
