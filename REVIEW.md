# Onafhankelijke review

## 1. Bepaal de te beoordelen versie

Lees [AGENTS.md](AGENTS.md), [SPEC.md](SPEC.md) en de acceptatiecriteria van het relevante issue. Leg de actuele basiscommit en PR-commit vast. Bekijk de volledige diff, bijbehorende tests en ruwe uitkomsten. Controleer eerdere opmerkingen opnieuw tegen deze commit. Citeer een bestaande fout alleen als die nog reproduceerbaar is.

## 2. Controleer de implementatie

- Toets de wijziging aan de productgrenzen, configuratieklassen en invarianten in AGENTS.md. Zoek naar gewijzigde defaults, uitgezette controles, hardcoded beleid, letterlijke `cgat_`-prefixen in authenticatiecode en onverklaarde uitzonderingen.
- Volg mutaties door opslag, events en herstel. Test dubbele aanvragen, onderbreking na een gedeeltelijke write, wijzigingen van revisie en verlopen leases. Controleer dat een concurrerende dispatch de opgeslagen kandidaten, revisie en deadline hergebruikt. Een retry mag geen tweede reservering of aanbod maken.
- Controleer contextannulering, synchronisatie, foutketens met `%w`, begrensde buffers en expliciete time-outs. Controleer JWT-algoritmen en subject, blokkeer SSRF en redirects bij webhooks en toets fouten aan RFC 9457 en de OpenAPI-contracten.
- Controleer alle fasen uit AGENTS.md §5 en de actuele CI-configuratie. Bij ILB-wijzigingen moeten dezelfde simulaties op native amd64 en arm64 dezelfde digests opleveren. Verifieer bij runnerwijzigingen ook de grenzen voor externe bijdragen.

## 3. Rapporteer per bevinding

Geef bestand en regel, trigger, aantoonbaar gevolg en de kleinste regressietest. Markeer ernst met `BLOCKER`, `SHOULD_FIX` of `NIT`. Noteer ontbrekend bewijs apart met de betreffende check en commit. Wachtende CI is geen aangetoonde codefout.

Gebruik `BLOCK_SCOPE_DRIFT` voor een geschonden productgrens, `REQUEST_CHANGES` voor concrete blokkades en `APPROVE` alleen met volledige verificatie en zonder blokkades. Houd de beoordeling open zolang vereist bewijs ontbreekt. Een review geeft geen uitvoeringsopdracht voor merge of release.

## 4. Regressies uit eerdere reviews

- Bewaak de beveiligingsminimumversie van oapi-codegen (v2.8.1) en de Valkey-versie in Compose en testcontainers. Behoud de overgang `claimed → running` bij renewal.
- Controleer of Vacuum de aanbevolen `spectral:oas`-regels laadt. Test regexen op echte ETags. Backslashes in ongequote YAML blijven letterlijk.
- Gebruik voor HTTP-clients de gedeelde transportlaag met een gekloond transport en expliciete time-out. Houd ACL-selectors beperkt tot de noodzakelijke keyspaces en commando's. Alleen `redis.Nil` betekent afwezigheid. Geef ACL-, netwerk- en clusterfouten door.
- Begrens rate-limiters, verwijder eerst verlopen items en kies daarna deterministisch het oudste item. Behoud CODEOWNERS voor hooks en modulebestanden. Gebruik NUL-gescheiden paden in hooks.

## 5. Review Log (Chronologisch)

| Datum (UTC) | PR | Linear Issue | Reviewer / Model | Verdict | Kernles / Open Actie |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 2026-11-24 | — | `P-1GR-36` | Init | `BASELINE` | Protocol ingericht vóór Wave-0 (`M0`: `1GR-1078`, `1GR-1080`, `1GR-1079`, `1GR-1077`). |
| 2026-11-24 | #4 / #5 | `1GR-1078..1080` | Deep Review | `REQUEST_CHANGES` -> PR #5 | Class-A AST-gat, `httpclient` timeout/clone, lease-wiskunde, `CODEOWNERS`, CI `concurrency` & `.githooks/` toegevoegd via PR #5. |
