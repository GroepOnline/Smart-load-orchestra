# SPEC-BUILD-EXEC-01 — v2.3 + v2.4

[Canonieke specificatie](https://app.notion.com/p/4217107ffb238182b472dd84620da490) · [Linear P-1GR-36](https://linear.app/1groeponline/project/smart-workload-orchestrator-spec-build-exec-01-512327e4739c)

## Normatieve scope

v2.4 wint van v2.3. Dit is de headless, API-first laag voor kortlevende CI-, build-, test- en gecontroleerde CD-workloads. Geen UI, MCP, agent- of experiment-entiteiten, fleet-services of automatiseringslaag. Linear leidt voor planning; deze repo voor code en PR's.

## Fundament (M0)

- Go 1.27; één `chef-server --planes=control,node,telemetry`, plus runner, bridge en CLI. Statische build met CGO uit, race-tests met CGO aan. De M0-binaries bieden nog geen runtime.
- Drie OpenAPI 3.1.2-contracten: Control (beheer), Node (enroll en workloadhand-off) en Telemetry (lezend behalve expliciet beveiligde mutaties). Sterke revisie-ETags, idempotentie en probleemresponses zijn transportcontracten.
- De 20 Draft 2020-12-schema's bestaan uit PlatformPolicy, AdapterType, Pool, System, Registration, ExecutionProfile, CacheStore, SecretRef, Source, Rule, Job, Attempt, DecisionTrace, Budget, RateCard, TenantQuota, Approval, ExclusiveLease, WebhookDestination en Event. Entiteiten hebben een vast geprefixte ULID, schemaversie, revisie en UTC-tijdstempels.
- Klasse A: geattribueerde protocollimieten in toegewezen adapters; Klasse B: trust roots aan de commandorand; Klasse C: beleid en leverancierslimieten als data. Bootstrapdefaults staan in `configs/bootstrap/`.
- Per vlak lokaal verifieerbare JWT. Vlak 2 gebruikt geen introspectie, verifieert node-subject en begrenst JWT-TTL tot de configureerbare Klasse-C waarde (default 600 s). Claim/renew vereisen `System.status == online`. Op Vlak 1/3 is introspectie configuratie-afhankelijk; bij onbeschikbare geconfigureerde introspectie krijgen mutaties 503. Reads blijven lokaal verifieerbaar.
- `accept_ttl_ms >= failover_budget_ms + heartbeat_interval_ms` en `running_lease_ttl_ms >= 3 * heartbeat_interval_ms + failover_budget_ms`. Standaard failoverbudget: 15000 ms.
- M0 is één foundation-PR voor 1GR-1078/1080/1079/1077. Volledige `VERIFY_PROFILE=m0 make verify` omvat OpenAPI/codegen, lint, race/coverage, echte Valkey Cluster-smoke en kwetsbaarheidsscan. Native amd64 en arm64 zijn nodig; de mergegate mag niet slagen als één architectuur niet slaagt.

## Normen voor opvolgende mijlpalen

- Valkey 9.0 minimum / 9.1 doel; Redis 7.2 / 8.2 fallback, geen propriëtaire modules. Start standalone met cluster-veilige sleutels. Kritieke write en WAITAOF gebruiken via DurabilityPin dezelfde verbinding; de clusteradapter kiest de primaire node.
- ILB-scoring in Go, met deterministische wiskunde, FMA-grenzen, microkwantisatie van gamma en mu en bitgelijke score/ranking over beide architecturen; sorteer gelijkstand op system_id. Geen beleid in Go-constanten.
- Lua beperkt zich tot atomaire single-slot transities met injecteerbare klokdata, integer-tellers, fencing en gecontroleerde scriptfouten. Budget reserve/release/reap/settle gebruikt positieve gehele schattingen en idempotente settle. Verlopen externe pogingen gaan naar reconciliatie, niet blind terug naar de wachtrij.
- Dispatchmodi shadow/canary/live, dedupe, burst-aanloop en productgrenzen zijn beleid. Vertrouwde en onvertrouwde cache-namespace blijven gescheiden. Runtime, volledige cluster-/ACL-suite en productiecutover horen niet in M0.
