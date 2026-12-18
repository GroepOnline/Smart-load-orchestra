# Milestone-aware verificatie en release-evidence

Dit document is de canonieke uitleg van de cumulatieve verificatieprofielen voor SPEC-BUILD-EXEC-01 v2.4. De profielen vervangen geen bestaande required checks en versoepelen geen enkele gate; ze bepalen alleen welke minimale mijlpaalbewijslagen op de exacte HEAD verplicht zijn.

## Actief profiel

De huidige source-of-truth in CI is:

```sh
VERIFY_PROFILE=m4 make verify
```

`m4` is actief omdat de M0–M3-bewijslagen cumulatief aanwezig zijn en `tests/integration/node` echte Valkey/server/runner-dispatch, lease-renewal, enrollment/auth, failover/reaper en fence-mismatch evidence bevat. PR #112 voegt aan de node-suite `TestM44ClusteredRuntimeEvidence` toe: live dispatch en runner-executie tegen een echte clustered Valkey met canoniek ACL-beleid, budget-settlement en lease-expiry/fencing; de proef controleert de vijf canonieke ACL-configuraties. De server gebruikt `acl_control` voor de workload. Geïntegreerd verkeer onder de overige vier rollen en een groene CI-run voor de kandidaat zijn vereist voor M4.4-acceptatie.

## Cumulatieve profielen

| Profiel | Minimale cumulatieve betekenis | Integratie-scope |
| --- | --- | --- |
| `m0` | Historische engineering-baseline | Alleen `TestM0ValkeyCluster` smoke in `tests/integration` |
| `m1` | M0 plus echte Valkey-cluster/ACL/CROSSSLOT bewijslagen | Hele root-suite `tests/integration` |
| `m2` | M1 plus echte Valkey/JWKS control-plane contractgate | `tests/integration/...`, inclusief `tests/integration/control` |
| `m3` | M2 plus bit-identieke ILB-simulator op native amd64 en arm64 | M2-integratie; de simulator zit in de verplichte native unit/race-suite van beide architecturen |
| `m4` | M3 plus node/runner conformance en live dispatchintegratie | M2-integratie plus verplichte `tests/integration/node` |

`m5`, `m6` en `m7` zijn bewust geen geldige `make verify`-releaseprofielen. Hun E2E-, chaos- en cutoverbewijs hoort in aparte acceptatiegates zodra die vlakken bestaan. Onbekende of nog niet bewezen profielen falen altijd fail-closed.

## CI-contract

`.github/workflows/verify.yml` heet nu `Milestone verification`. De stable check-namen blijven ongewijzigd:

- `verify (amd64)`
- `verify (arm64)`
- `verify-cluster`
- `verify`

De workflow leidt het actieve verificatieprofiel standaard dynamisch af uit `VERIFY_PROFILE` in `GNUmakefile`; `workflow_dispatch` kan optioneel een expliciet cumulatief profiel (`m0`–`m4`) meegeven voor historische reproduceerbaarheid. De aggregatiejob schrijft na groene lanes een artifact `milestone-evidence` met schema-versie, profiel, exacte `github.sha`, run-id en de vereiste check-namen. Het artifact is bewijsmetadata, geen vervanging voor de checks zelf.

## Release-evidence gate

`.github/workflows/release.yml` valideert eerst de bestaande exact-head required checks. Daarna geldt:

1. Tags met prerelease `-m<N>` vereisen minimaal profiel `m<N>` in het milestone-artifact van dezelfde target-SHA.
2. `m0` is historisch: die engineering-prerelease krijgt geen terugwerkende artifact-verplichting, maar blijft wel de exact-head required checks nodig hebben.
3. Tags zonder `m<N>`-prerelease vereisen alsnog een geldig milestone-artifact op exact dezelfde SHA; publicatie zonder evidence failt closed.
4. Artifact-publicatie blijft losstaan van deployment, runtime-rollout en workload-cutover.

De autonome tagger (`auto-tag.yml`) leidt het actieve mijlpaalprofiel dynamisch
af uit `VERIFY_PROFILE` (met fallback naar `GNUmakefile`) en gebruikt dezelfde
fail-closed validatie met `--expected-profile "$expected_profile"` voordat hij
een tag met suffix `-$expected_profile` maakt en `release.yml` via
`workflow_dispatch` start. Hij wacht begrensd op nog lopende exact-head checks
en controleert bij een bestaande tag of zowel de vereiste GitHub Release-assets
(`amd64`/`arm64`-tarballs en `SHA256SUMS`) als de GHCR `chef-relay`
OCI-imagetags volledig aanwezig zijn; bij een onvolledige release hervat hij
alleen de ontbrekende release-dispatch, zonder de tag te verplaatsen.

Het releaseproces legt het gevalideerde profiel ook in de release notes vast. Linear en Notion moeten per release alleen verwijzen naar de exacte tag, target-SHA, verification-run en release-run; schrijf geen afleidbare of handmatig verzonnen status als bewijs.

## Profiel verhogen

Een profielverhoging mag alleen in dezelfde PR als het nieuwe bewijs landen:

1. Voeg de ontbrekende integratie- of acceptatietests toe.
2. Verhoog `VERIFY_PROFILE` in `GNUmakefile` (zowel `.github/workflows/verify.yml` als `.github/workflows/auto-tag.yml` leiden het actieve profiel hieruit af).
3. Bewijs alle vijf bestaande verificatiefasen en beide native architecturen op exact-head CI.
4. Werk dit document, `docs/RELEASE.md` en `docs/READINESS.md` in dezelfde PR bij.

Voor `m4` moet `tests/integration/node` echte live dispatch/runner-evidence bevatten. De aanwezigheid van alleen mock conformance is niet voldoende. De M4.4-clusterproef verandert het profielnummer niet; ze maakt de bestaande `m4`-integratielaag strenger.
