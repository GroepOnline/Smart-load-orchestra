# CI-03 evidence

- [`workload-contract.md`](workload-contract.md): workloadklassen, resourceprofielen, secretklassen, artifact/cache- en isolationcontract.
- [`workload-catalog.json`](workload-catalog.json): machineleesbaar manifest van de evidence snapshot van bestaande CI-jobs. De workloadrows staan in hash-verified `workload-catalog.workloads-*.json` shards zodat geen enkel tracked bestand de repository large-file limiet overschrijdt.
- [`workload-catalog.schema.json`](workload-catalog.schema.json): versioned schema voor de catalogusvorm (`ci03-o1-o3/v3` met canonieke repo-/tree-provenance, verplichte governance-coverage, multi-runtime toolchain-evidence en trust/capability-prefiltervelden).
- [`workload-sample.json`](workload-sample.json): klein sample-manifest dat tegen hetzelfde schema valideert.
- [`workload-fit-review.md`](workload-fit-review.md): O3 fitreview, go/no-go conclusie en beperkingen.
- [`shadow-parity-contract.md`](shadow-parity-contract.md): comparatorcontract voor O4 shadow/parity-resultaten.
- [`shadow-cohort.json`](shadow-cohort.json): expliciete shadowcohort met vereiste gates en eerlijke evidence-status.
- [`shadow-fixture/`](shadow-fixture/): deterministische 20-event harnessfixtures voor de comparator.

Deze artifacten zijn shadow/parity-input. Ze voeren geen cutover uit en muteren geen productie, hosts, secrets, DNS of Cloudflare.
