# CI-03 impact- en dedupecontract O2

Dit is het schema-delta voor `1GR-1198`. Het is een additive, backwards-compatible uitbreiding op schemaversie `1.0`; er komt geen 21e canonieke entity bij. Het autoriseert geen cutover, deployment, hostmutatie, secretmutatie, DNS- of Cloudflare-mutatie.

## Contract

`Job.impact` is optioneel voor legacy jobs. Als het object aanwezig is, zijn de velden hieronder verplicht, behalve waar expliciet anders vermeld:

| Veld | Rol in identiteit of reuse |
| --- | --- |
| `workload_id` + `workload_version` | Welke gecatalogiseerde workload dit is |
| `repo` + `source_id` | Repository en interne sourcebinding |
| `head_sha` + `tree_sha` | Exacte commit/tree waarop de scan en run betrekking hebben |
| `current_head_sha` | Optionele freshness-evidence van de huidige branchhead; verplicht voor CD-admission, geen identiteitsinput |
| `freshness_ref` | Optionele exacte `refs/heads/`-, `refs/tags/`-, `refs/pull/<positive-number>/merge`- of `refs/heads/gh-readonly-queue/<base>/pr-<number>-<40-hex>`-ref die direct vóór lokale uitvoering nog steeds op `head_sha` moet wijzen; geen identiteitsinput |
| `command` | Portable commando dat de workload uitvoert |
| `lockfile_digest` | Lockfile-input van de dependencyresolutie |
| `platform` | OS/architectuur van de gewenste execution identity |
| `trust_tier` | Trustcontext van de job; zit al op `Job` en wordt in de hash meegenomen |
| `policy_digest` | Exacte impact/dedupepolicy-input die de scanner gebruikte |
| `scan_freshness_sec` | Maximale leeftijd waarop scan-evidence reuse mag autoriseren |
| `dependency_closure` | Benoemde, gepinde dependency-inputs met `sha256:` digest |
| `unknown_changes` | Fail-closed signaal dat de scanner niet alle wijzigingen kan classificeren |
| `source_event` | Optioneel canoniek direct-source workflowmanifest voor private/internal lokale admission; bevat exacte event/ref/pull-number provenance, workflow identity, lane-onafhankelijke capabilityinputs en de gevalideerde trust/capability-classificatie |

`scanned_at` bepaalt alleen of scan-evidence op dit moment vers genoeg is; `current_head_sha` is deployment-freshness-evidence voor CD-admission. `freshness_ref` is execution-freshness-evidence voor directe lokale source-admission: de runner vergelijkt die exacte ref direct vóór materialisatie/uitvoering opnieuw met de immutable `head_sha`. Alle drie zijn bewust geen identiteitsinputs. De canonieke identity is `sha256:` over een gesorteerde dependency closure plus de velden hierboven. Daardoor verandert SHA/tree, command, lockfile, platform, trust, policy, scanfreshness, workload, repo, source, dependency closure of `unknown_changes` de identity. Als `source_event` aanwezig is, horen eventtype, ref/pull-number provenance, workflow path/job/blobidentity, trigger events, execution semantics, selectorstate, untrusted-ephemeral targetindicator, lane-onafhankelijke capabilityinputs, findingcodes en classificatiemode/schemaversie wél bij die identiteitsinput; `classification_observed_at` is alleen observatiebewijs en verandert de canonieke workloadidentity niet.

Voor `create:job` idempotency-vergelijking normaliseert de control-plane daarom alleen dat observatie/freshness-bewijs (`scanned_at`, `current_head_sha`, `freshness_ref`, `classification_observed_at`) uit de requesthash. Workloadidentity-inputs zoals head/tree, command, platform, trust, policy, dependency closure en source-eventcontract blijven wel mismatch-fail-closed. Daardoor convergeert een herhaalde onafhankelijke classificatie-observatie van exact dezelfde immutable head/source op dezelfde idempotente control-plane job zonder observatietijd te verzinnen.

## Reuse-semantiek

- Zonder `impact` blijft het bestaande legacy-gedrag exact bestaan: dedupe op tenant + `idempotency_key` + queued state.
- Met `impact` gebruikt dedupe de canonieke impactidentity in plaats van alleen de idempotency key. Twee verschillende leveringen van dezelfde bewezen workload kunnen daardoor dezelfde queued run delen.
- `unknown_changes=true` of een stale scan betekent altijd een volledige nieuwe run; er wordt nooit gereused.
- `dedupe_policy` blijft bestaande Class-C data: `none`, `drop_if_queued` of `supersede_queued`.
- `scan_freshness_sec=0` staat geen reuse toe.

## DecisionTrace

`DecisionTrace.impact` legt bij impact-aware jobs vast:

- de canonieke `identity_sha256`;
- de gebruikte inputs inclusief dependency closure;
- of de scan fresh was;
- `reuse_decision`: `none`, `drop_if_queued` of `supersede_queued`;
- de reused of superseded job ids;
- de reden (`no_queued_match`, `reused_queued_match`, `superseded_queued_matches`, `unknown_changes`, `stale_scan`, `dedupe_policy_none`).

Elke impact-aware admission schrijft een eigen impact-DecisionTrace, ook in `shadow`/`canary`, zodat CI-03 shadowbewijs niet afhangt van live autoriteit. Die admissiontrace heeft bewust geen placement-candidates. Bij `drop_if_queued` verwijst `trace.job_id` naar de bestaande queued job die wordt hergebruikt; bij een nieuwe full/superseding run naar de nieuwe job. Wanneer die nieuwe job wordt geplaatst — in elke dispatchmode, dus ook in `shadow` en `canary` — krijgt de normale dispatch-DecisionTrace daarnaast dezelfde impactverklaring bij de placement-candidates.

## Grenzen

- De control plane maakt het contract deterministisch en fail-closed, maar bewijst nog niet dat een externe scanner de inputs waarachtig heeft berekend. Een vertrouwde scanner/producerkoppeling is aparte O2/O4-scope.
- `scan_freshness_sec` is een producent-geasserteerde waarde. De control plane dwingt alleen intern consistente freshness af (`age < scan_freshness_sec`); er is bewust géén bovengrens in de code. Een enorme waarde betekent dus "de producer vraagt (vertrouwen) om onbeperkt reuse", geen geverifieerde waarheid. Bind deze waarde per bron/profiel in de Class-C policy waar reuse-toestemming aan is gekoppeld; behandel een ontbrekende of enorme freshness bij niet-vertrouwde producers als ongeldig.
- Legacy jobs zonder `impact` krijgen geen impactverklaring; ze blijven expliciet legacy en mogen niet als CI-03 paritybewijs tellen.
- `freshness_ref` is optioneel in het canonieke schema voor backwards-compatibiliteit. De directe push/pull_request/merge_group admission in deze slice moet hem wél zetten; de runner handhaaft hem alleen wanneer hij aanwezig is. Daardoor kan een legacy impactjob zonder die ref niet als bewijs van de private/directe lokale route gelden.
- `source_event` is eveneens optioneel voor legacy en `workflow_job`-compatibiliteit. Directe push/pull_request/merge_group admission moet dit object vóór de control-plane POST materialiseren in `Job.impact`; classificatie in alleen bridgepolicy geldt niet als canoniek workloadmanifest. `push` gebruikt exacte `refs/heads/`- of `refs/tags/`-refprovenance zonder pull-number; same-repository `pull_request` gebruikt exacte candidate branch-refprovenance plus positief pull-number in `source_event`, terwijl de executiehead/tree zelf de geverifieerde immutable merge-commit op `refs/pull/<n>/merge` is. `merge_group` gebruikt de exacte volledige `refs/heads/gh-readonly-queue/<base>/pr-<number>-<40-hex>` queue-ref zonder pull-number in `source_event`; de executiehead/tree is de geverifieerde immutable queue-commit op diezelfde ref, met authenticated readback dat de payload-`base_sha` exact de eerste parent van die commit is zoals GitHubs webhookcontract die als parent commit definieert. Het manifest moet de concrete trigger dragen, homogeneous execution semantics hebben (`EXACT_SOURCE_EVENT` voor push en merge_group, `CANDIDATE_MERGE_EVENT` voor pull_request), een statische selector rapporteren en een complete clean lane-onafhankelijke capabilityinput hebben: geen write-permissions, environment, secret-references of inherited secrets, deploy/host-control-, sudo/docker-taal, Actions-artifactdependency of provenance-attestation. De oorspronkelijke YAML-lane is evidence maar niet de Smart-executielane; `target_untrusted_ephemeral=false` mag daarom een hosted migratiekandidaat zijn. `GITHUB_HOSTED` en `MISSING_SCALE_SET_GROUP` zijn de enige toegestane informationele findingcodes voor een dergelijke kandidaat omdat ze alleen de oorspronkelijke lane beschrijven; andere findings blijven fail-closed. Voor `merge_group` worden alleen `checks_requested` admissions uitgevoerd; `destroyed` is expliciete lifecycle-evidence die deze lane overslaat en geen cancellation- of queue-managementautoriteit is. Queue-composition ancestry buiten die contractuele parentbinding wordt niet geïnterpreteerd, en merge-queue activering/merge zelf blijft buiten scope. `pull_request_target` heeft trusted-base semantics en is nooit ordinary candidate execution. Classificatieoutput blijft inputbewijs; deze canonieke manifestatie is zelf geen executie- of evidencepublicatiebewijs.
- Als recovery na een crash de oorspronkelijke dedupecontext niet meer kan reconstructureren, gebruikt de trace de eerlijke reden `recovered_without_dedupe_context` in plaats van een verzonnen reuseverklaring.
