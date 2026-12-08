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
- **Exacte Lua/Go-grens:** Alle floating-point ILB-wiskunde (`float64()` FMA-guard, `score_micro`, top-K per `budget_ref`, CAS/geordende EWMA/UCB1-updates) leeft in Go; Lua doet alleen O(1) atomaire overgangen + integer-tellers (`err_streak`, `inflight`) met `now_ms` via `ARGV` en gepinde `MareterForKey` + `WaitAOF`.