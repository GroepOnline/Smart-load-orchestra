# Dependency policy — minimum release age & supply-chain guards

Uitvoerbaar beleidsdocument voor dependency-updates in
`GroepOnline/Smart-load-orchestra`. `AGENTS.md` §2 definieert de stack-
invarianten en §5 de verificatiegates; dit document beschrijft hoe updates
die invarianten ereheren. Bij conflicten wint `AGENTS.md` (SPEC v2.4).

## 1. Minimum release age: 7 dagen (`cooldown`)

- **Regel:** Geen niet-security dependency-update (Go-module, GitHub Action
  of container-image) mag binnen **7 dagen** na publicatie van de upstream
  release worden geadopteerd.
- **Handhaving:** `.github/dependabot.yml` zet `cooldown.default-days: 7` op
  elk ecosysteem (`gomod`, `github-actions`, `docker`). Dependabot opent de
  update-PR pas nadat de cooldown is verstreken; handmatige updates vallen
  onder dezelfde regel (zie §5).
- **Rationale (supply-chain):** Het merendeel van supply-chain-aanvallen op
  package-registers (gecompromitteerde maintainer-accounts, malicious
  releases, protestware, dependency-confusion) wordt binnen de eerste uren
  tot dagen na release zichtbaar en teruggedraaid. Een quarantaineperiode
  van 7 dagen laat registry-signalen, security-advisories en
  community-reacties de versie vangen voordat die `main` bereikt. Dit is de
  equivalente afweging als `minimumReleaseAge` bij package-managers en de
  Socket Security cooldown-feature.

## 2. Security fast-track (uitzondering op de 7 dagen)

De cooldown geldt **niet** voor security-advisories met severity **Critical**
of **High**:

- De advisory moet geverifieerd zijn via een van: GitHub Security Advisory /
  Dependabot security alert, een `govulncheck`-finding (GO-YYYY-NNNN), of een
  Socket Security alert.
- De PR-body moet de **advisory-ID** vermelden (CVE, GHSA of GO-nummer), een
  link naar de advisory, en het verificatie-resultaat (`go tool
  govulncheck ./...` voor/na, Socket check).
- De fast-track dekt alleen de gepatchte versie die de advisory sluit;
  overige updates in dezelfde PR blijven aan de cooldown onderhevig.
- Dependabot security updates zijn gescheiden van version updates en vallen
  niet onder `cooldown`; zij worden als separate security-PRs geopend.

## 3. Banned modules (depguard — AGENTS.md §2)

De volgende modules zijn **verboden** in `go.mod` en code, afgedwongen via
`depguard` in `golangci-lint` (`verify-lint`):

| Module | Reden |
| --- | --- |
| `github.com/docker/docker` | Bekende kwetsbaarheid GO-2026-4883; gebruik `moby/moby/client` |
| `github.com/gorilla/websocket` | Vervangen door `coder/websocket` (AGENTS.md §2) |
| `github.com/modelcontextprotocol/go-sdk` | MCP is buiten scope v1 (AGENTS.md §1) |

Een PR die een van deze modules introduceert of upgradet faalt op lint en
wordt geblokkeerd. De lint-config en arch-tests zijn CODEOWNERS-beschermd;
wijzigingen daaraan vallen onder §5 anti-gate-gaming.

## 4. Minimum version floors (AGENTS.md §2)

| Component | Floor | Opmerking |
| --- | --- | --- |
| Go toolchain | `1.27.x` | `go.mod` `go`/`toolchain` directives |
| Valkey | `9.0` min, `9.1` doel | Compatibel met Redis `7.2+` / `8.2+` |
| Redis | **niet `8.0`** | EOL 1 december 2026 |
| `oapi-codegen` | `>= v2.8.1` | GHSA-qf68-jmvg-6fww |
| `jsonschema/v6` | `>= v6.0.3` | |
| `jwx/v4` | `>= v4.6.0` | |

Ook de via `go tool` gepinde CLI-tools (`golangci-lint`, `revive`, `vacuum`,
`govulncheck`) vallen onder dezelfde cooldown- en reviewregels.

Dependabot-updates die onder een floor vallen of een verboden Redis-versie
voorstellen worden niet geaccepteerd. Minor+patch-updates komen gegroepeerd
binnen per ecosysteem; **major bumps** komen als individuele PRs en vereisen
expliciete handmatige beoordeling tegen deze floors en de banned-lijst.

## 5. Verificatie op elke dependency-PR

Voor elke dependency-update-PR (Dependabot of handmatig) moet exit-code 0
gelden voor:

```sh
go mod tidy                 # consistente go.mod/go.sum
go tool govulncheck ./...   # geen bekende kwetsbaarheden
make verify                 # alle 5 fasen uit AGENTS.md §5
```

Daarnaast moet de **Socket Security**-check op de PR groen zijn
(supply-chain-signalen: malware, protestware, telemetry, leeftijd van release).

## 6. Review & merge

- Dependabot wijst `@MisterWanted` als reviewer toe en labelt PRs met
  `dependencies` plus `go` / `ci` / `docker` per ecosysteem.
- **Geen auto-merge.** Merge vereist een groene `verify`-check, de Socket
  Security check, en CODEOWNERS-review waar van toepassing
  (`.github/CODEOWNERS`).
- Security fast-tracks (§2) mogen de cooldown overslaan maar nooit de
  verificatiegates in §5.
