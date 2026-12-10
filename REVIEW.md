# REVIEW.md — Onafhankelijk Code-Review, Context- & Leerprotocol (Model-Agnostisch)

Dit bestand is het **lichte review-brein en geheugen** van `GroepOnline/Smart-load-orchestra`. Het werkt identiek voor **elk model of elke review-agent** (Google Antigravity, Gemini, Claude, Codex of menselijke reviewer) zodat elke PR van Devin onafhankelijk en steeds slimmer wordt gekeurd.

## 1. Context-Protocol (verplicht vóór elke review)

Lees in deze vaste volgorde vóór je één regel commentaar schrijft:

1. **`AGENTS.md`** — harde architectuurregels, 17 kern-entiteiten, versiepins en `make verify`-poorten.
2. **`REVIEW.md` (dit bestand)** — vooral Sectie 4 (*Geleerde Patronen & Valkuilen*) en Sectie 5 (*Review Log*), zodat eerder afgekeurde patronen niet opnieuw doorlippen.
3. **Linear-issue (`1GR-xxxx`) & Notion `SPEC-BUILD-EXEC-01` (v2.3)** — controleer of de PR binnen het toegewezen atoom/milestone van project `P-1GR-36` blijft.
4. **Volledige PR-diff + echte CI-/`make verify`-output** — vertrouw nooit alleen op de PR-samenvatting van de bouwer.

## 2. Drie-Laags Code Review Checklist

### Laag A — Scope, Spec & Zero-Hardcode Gate (Hard Blocker)
- **Geen scope-drift:** Geen UI-code, geen `MCP` / `POST /mcp` / `modelcontextprotocol/go-sdk`, geen `Agent`/`Experiment`-entiteiten (`/agents`, `/experiments`, `origin_chain`, `llm_tokens`), geen `chefgroep-fleet` of `PLT-AUT-01` Automations.
- **Zero-Hardcode (Klasse A/B/C):** Geen leveranciersnamen, provider-limieten (`100 MiB`, `63 dagen`), ILB-drempels, timers of letterlijke `cgat_`-prefixes in niet-test Go-code. Elke Klasse-A constante heeft een `source:` (URL) en `checked:` (`YYYY-MM-DD`) commentaar.
- **Exacte Lua/Go-grens:** Alle floating-point ILB-wiskunde (`float64()` FMA-guard, `score_micro`, top-K per `budget_ref`, CAS/geordende EWMA/UCB1-updates) leeft in Go; Lua doet alleen O(1) atomaire overgangen + integer-tellers (`err_streak`, `inflight`) met `now_ms` via `ARGV` en gepinde `MasterForKey` + `WaitAOF`.
- **Geen stiekeme shortcuts:** Geen ongefundeerde `//nolint`, geen uitgeschakelde linters, geen `time.Now()` in `internal/{domain,ilb,redisstore}`.

### Laag B — Echte Go & Distributed-Systems Code Review
- **Concurrency & races:** Geen gedeelde mutabele state zonder lock/channel; geen read-modify-write op Valkey-floatstats (moet CAS of strikt per-pool geordende outbox zijn); `context.Context` overal doorgegeven en netjes geannuleerd.
- **Fencing & Failure Modes:** Strikte fencing (`presented_fence ~= current_fence` → `409 ERR_FENCE_MISMATCH`); `chef-runner` gebruikt monotone klok voor self-fencing; verlopen leases op `jit_ephemeral`, `external-ci`, `http-burst` en `cd` gaan naar `reconciling` (nooit blind terug naar `queued`).
- **Beveiliging & Netwerk:** Vlak 2 (`/v1/node/*`) uitsluitend lokale JWKS JWT (`jwt.sub == path.sysId`, geen `alg: none`/`HS256`); SSRF-proof dialer zonder 3xx-redirects op outbound webhooks; verplichte `User-Agent: chefgroep-exec-<component>/<version>` op elke uitgaande Go HTTP-client; nul plaintext secrets in Valkey of logs.
- **Idiomatisch Go & Kwaliteit:** Errors wrappen met `%w`, nooit errors stil negeren (`_ = ...`), RFC 9457 foutcodes conform OpenAPI 3.1.2, begrensde buffers (geen onbegrensde goroutines of log-arrays), heldere naamgeving en kleine, testbare functies.

### Laag C — Verificatiebewijs
- Alle 5 fasen van `make verify` zijn aantoonbaar groen (exit-code `0`): `verify-openapi`, `verify-lint`, `verify-unit-pbt-cov`, `verify-cluster`, `verify-security`.
- Coverage voldoet aantoonbaar aan `>= 85%` (`domain`, `ilb`, `redisstore`) en `>= 80%` (overige pakketten).
- Bij wijzigingen aan `internal/ilb`: 10-seed ChaCha8 simulator + `amd64`/`arm64` determinisme groen.

## 3. Output-Formaat per PR-Review

Geef als review-agent altijd één strak verdict:
- **`APPROVE`** — Alle 3 lagen groen; klaar voor merge door Joep.
- **`REQUEST_CHANGES`** — Concrete `file:line` bevindingen opgedeeld in `[BLOCKER]` (moet opgelost vóór merge), `[SHOULD_FIX]` en `[NIT]`.
- **`BLOCK_SCOPE_DRIFT`** — PR raakt buiten-scope domeinen of breekt harde architectuurinvarianten.

## 4. Geleerde Patronen & Valkuilen (Review-Brain)

*(Vul dit blok na elke PR aan met 1–3 korte, herbruikbare regels zodra een foutpatroon of ontwerpkeuze terugkeert. Houd het compact en actueel.)*

- **[Baseline v2.3]** Controleer altijd of `oapi-codegen >= v2.8.1` (GHSA-qf68-jmvg-6fww) en `Valkey 9.0/9.1` (geen Redis 8.0) zijn gepind in `go.mod` en `docker-compose`/testcontainers.
- **[Baseline v2.3]** `If-None-Match: *` geldt voor create-only `PUT` (`412` als al bestaat); `If-Match: "rev-<n>"` voor updates/deletes (`428`/`412`).
- **[Baseline v2.3]** Gebruik `claimed` uit v2.2 (geen extra `assigned`-staat); `renew_lease.lua` zet `claimed → running`.

- **[Les uit PR #4]** Controleer altijd of `api/vacuum-ruleset.yaml` niet op `extends: []` staat (anders geeft Vacuum 100/100 zonder standaard OAS-regels).
- **[Les uit PR #4]** Elke `const` in Klasse-A pakketten (`internal/{runtime,github,storage,webhook}`) moet verplicht `source:` + `checked:` hebben — ook zonder `"class a"` in het commentaar.
- **[Les uit PR #4]** Zet op elke `http.Client` een expliciete `Timeout` en gebruik `DefaultTransport.Clone()`.

### Continual-Learn Wave 2 Findings

- **Vacuum ruleset-naam:** `vacuum` gebruikt `spectral:oas` (niet `vacuum:oas`) voor ingebouwde OpenAPI-regels; controleer altijd lokaal of `extends: [[spectral:oas, recommended]]` groen blijft met de `GNUmakefile`-flags (`vacuum lint -d -e`) voordat de ruleset wordt aangescherpt.
- **Ongequote YAML-regexen:** Ongequote YAML-scalars (`pattern: ^"rev-[0-9]+"$`) interpreteren backslashes letterlijk; gebruik nooit letterlijke `\"` escapes in ongequote regex-patterns.
- **CODEOWNERS-dekking:** Neem `/.githooks/`, `/go.mod` en `/go.sum` altijd op in `.github/CODEOWNERS` zodat lokale Git-hooks en dependency-pins niet ongezien gewijzigd worden.
- **Veilige bestandsnaam-handling in Git hooks:** Quote staged bestandsnamen altijd veilig (bijv. via `git diff --cached -z` met `while IFS= read -r -d ''` en `"${staged_go[@]}"` of `xargs -0`) zodat spaties en speciale tekens veilig werken.

- **Valkey ACL-keyspaces bij gesplitste planes:** Match elke plane-ACL exact op de gebruikte keyspaces en commando's. Extra schrijfcommando's voor een kleiner keyspace horen in een expliciete Valkey ACL-selector (zoals `+set`/`+getdel` alleen onder `%RW~{tenant:*}:ws-ticket:*`), nooit als rootgrant naast bredere stream-keyspaces.
- **Precieze `redis.Nil`-mapping:** Map bij Valkey-reads/deletes (zoals `GetDel`) uitsluitend `errors.Is(err, redis.Nil)` naar `ErrNotFound`; geef echte transport-, cluster- of ACL-fouten (`NOPERM`, timeouts) altijd gewrapt (`%w`) terug.
- **Begrensde in-memory rate-limiters:** Begrens elke in-memory IP/client-map met een expliciete `maxEntries`-limiet waarbij bij overschrijding eerst verlopen entries worden opgeschoond en daarna deterministisch de oudste entries worden geëvicteerd.

## 5. Review Log (Chronologisch)

| Datum (UTC) | PR | Linear Issue | Reviewer / Model | Verdict | Kernles / Open Actie |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 2026-11-24 | — | `P-1GR-36` | Init | `BASELINE` | Protocol ingericht vóór Wave-0 (`M0`: `1GR-1078`, `1GR-1080`, `1GR-1079`, `1GR-1077`). |
| 2026-11-24 | #4 / #5 | `1GR-1078..1080` | Deep Review | `REQUEST_CHANGES` -> PR #5 | Class-A AST-gat, `httpclient` timeout/clone, lease-wiskunde, `CODEOWNERS`, CI `concurrency` & `.githooks/` toegevoegd via PR #5. |
