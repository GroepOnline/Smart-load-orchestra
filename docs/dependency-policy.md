# Dependency policy — minimum release age & supply-chain guards

Uitvoerbaar beleidsdocument voor dependency-updates in
`GroepOnline/Smart-load-orchestra`. `AGENTS.md` §2 definieert de stack-
invarianten en §5 de verificatiegates; dit document beschrijft hoe updates
die invarianten respecteren. Bij conflicten wint `AGENTS.md` (SPEC v2.4).

## 1. Minimum release age: 7 dagen (`cooldown`)

- **Regel:** Geen niet-security dependency-update (Go-module, GitHub Action
  of container-image) mag binnen **7 dagen** na publicatie van de upstream
  release worden geadopteerd.
- **Handhaving:** `.github/dependabot.yml` zet `cooldown.default-days: 7` op
  elk ecosysteem (`gomod`, `github-actions`, `docker-compose`). Dependabot
  opent de update-PR pas nadat de cooldown is verstreken; handmatige updates
  vallen onder dezelfde regel (zie §5).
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
wijzigingen daaraan vallen onder `AGENTS.md` §5 (anti-gate-gaming).

### 3.1 Interne plane- en binary-importgrenzen (`depguard` + `TestPackageLayeringBoundaries`)

Naast externe module-bans dwingt `golangci-lint` (`depguard` in `.golangci.yml`)
én de transitieve importgraaftest `TestPackageLayeringBoundaries` in
`tests/architecture_test.go` strikte interne scheiding af tussen gedeelde
packages, edge-binaries en de drie planes:

| Scope / laag | Toegestane gedeelde packages | Verboden directe én transitieve imports |
| --- | --- | --- |
| Edge-binaries (`cmd/chef-cli`, `cmd/chef-runner`, `cmd/chef-bridge`) | `internal/auth` (client-safe), `internal/bootstrap` (schema/import), `internal/redact`, `internal/httpapi/problem`, `internal/runtime` (alleen `chef-runner`) | `internal/redisstore`, `internal/authstore`, `internal/bootstrap/valkey`, `internal/observability`, `github.com/redis/go-redis/v9`, `github.com/getsentry/sentry-go` |
| Gedeeld `internal/auth` | Pure interfaces (`RevocationStore`), DPoP-signing, token sources, `UserContextHook` | `internal/redisstore`, `github.com/redis/go-redis/v9`, `internal/observability`, `github.com/getsentry/sentry-go` |
| Gedeeld `internal/bootstrap` | Schema-validatie en config-import | `internal/redisstore`, `github.com/redis/go-redis/v9`, `internal/bootstrap/valkey` |
| Plane 1 Control (`internal/httpapi/control`, `internal/control`) | `internal/httpapi/authz`, `internal/httpapi/problem`, `internal/auth`, `internal/redisstore` | `internal/runtime`, `internal/storage`, `github.com/aws/aws-sdk-go-v2/aws/signer/v4`, `internal/ilbsim`, `internal/telemetryapi` |
| Plane 3 Telemetry (`internal/telemetryapi`) | `internal/httpapi/authz`, `internal/replayschema`, `internal/httpapi/problem`, `internal/auth`, `internal/redisstore` | `internal/httpapi/control`, `internal/control`, `internal/runtime`, `internal/ilbsim` |
| Multi-plane server (`cmd/chef-server`) | Plane 1/2/3 HTTP-handlers, `internal/authstore`, `internal/bootstrap/valkey`, `internal/observability`, `internal/storage` (voor Plane 2/3 artifact-presigning) | `internal/runtime`, `internal/ilbsim` |

Server-only adapters horen in expliciete server-packages (`internal/authstore`,
`internal/bootstrap/valkey`), gedeelde HTTP-autorisatie in `internal/httpapi/authz`,
gedeelde redactie-helpers in `internal/redact` en gedeelde replay-schema's in
`internal/replayschema`. Nieuwe cross-plane of edge-naar-store imports falen
automatisch in zowel `golangci-lint run` als `go test ./tests/...`.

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
(supply-chain-signalen: malware, protestware, telemetry, leeftijd van release
en licentiebeleid — zie §6).

## 6. Licentiebeleid & Socket `License policy violation`-triage

Alle directe en transitieve dependencies én container-images moeten voldoen
aan dit licentiebeleid en aan `AGENTS.md` §2 (geen propriëtaire
Valkey/Redis-modules):

- **Toegestaan (OSI-permissive):** `MIT`, `Apache-2.0`, `BSD-2-Clause`,
  `BSD-3-Clause`, `ISC`, `Zlib`, `Unlicense` / `CC0-1.0` (waaronder Valkey
  `9.0`/`9.1` onder `BSD-3-Clause`).
- **Alleen met expliciete maintainer-review (zwakke file-level copyleft):**
  `MPL-2.0` — uitsluitend indien er geen MPL-2.0-bronbestanden worden
  gewijzigd of geforkt en statische Go-linking geen copyleft-verplichting op
  onze eigen code oplegt.
- **Verboden:**
  - Sterke copyleft in runtime- of build-dependencies (`GPL-*`, `AGPL-*`,
    en `LGPL-*` bij statische Go-linking).
  - Niet-OSI / source-available licenties (`SSPL`, `RSALv2`, `BSL`,
    `Commons Clause`).
  - Propriëtaire store-modules of non-OSI Redis-modules (`AGENTS.md` §2).

### Triage- en waiver-workflow bij Socket `License policy violation`

Wanneer Socket Security een `License policy violation`-alert op een PR meldt:

1. **Classificeer de melding:** inspecteer het exacte pakket, het bestandspad
   en de gerapporteerde licentie in de Socket-rapportage.
2. **Echte runtime-/gecompileerde verboden licentie → BLOKKEER:** de PR mag
   **niet** worden gemerged. Vervang de dependency door een toegestaan
   alternatief of wijs de upgrade af.
3. **Geverifieerde false positive in transitieve test-fixtures:** controleer
   aantoonbaar (bijv. via `go list -deps` en pad-inspectie) dat de gevlagde
   bestanden uitsluitend niet-meegeleverde testdata/fixtures betreffen die
   niet in `cmd/chef-*`-binaries terechtkomen (zoals transitieve
   `testdata/`-bestanden in `github.com/alecthomas/chroma/v2` gevlagd voor
   `GPL-2.0-or-later` en `Font-Awesome-Free-License-6.x`).
4. **Documenteer en vraag org-waiver aan:** leg pakket, versie, exact
   bestandspad, licentie en verificatiebewijs vast in de PR-beschrijving of
   een review-comment, en vraag een org-level Socket-waiver aan.
5. **Waiver-bevoegdheid:** uitsluitend een repository-maintainer / CODEOWNER
   (`@MisterWanted` / `@ChefGroep`) mag een org-level Socket-waiver
   goedkeuren en vastleggen. Coding-agents mogen een licentie-alert nooit
   zelf omzeilen, onderdrukken of goedkeuren.

## 7. Review & merge

- Dependabot wijst `MisterWanted` toe via `assignees` (zonder `@`-prefix).
  GitHub heeft het oude `reviewers`-veld in `dependabot.yml` uitgefaseerd;
  automatische review-routing wordt daarom afgedwongen via
  `.github/CODEOWNERS`.
- Dependabot labelt PRs met bestaande repository-labels:
  - `gomod` en `docker-compose`: `type:chore`, `area:deps`
  - `github-actions`: `type:chore`, `area:deps`, `area:ci`
- **Geen auto-merge.** Merge vereist een groene `verify`-check, een groene
  Socket Security-check (inclusief licentiebeleid §6 of gedocumenteerde
  CODEOWNER-waiver), en CODEOWNERS-review waar van toepassing
  (`.github/CODEOWNERS`).
- Security fast-tracks (§2) mogen de cooldown overslaan maar nooit de
  verificatiegates in §5 of het licentiebeleid in §6.
