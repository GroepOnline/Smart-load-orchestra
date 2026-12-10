# CI-03 evidence

- [`workload-contract.md`](workload-contract.md): workloadklassen, resourceprofielen, secretklassen, artifact/cache- en isolationcontract.
- [`workload-catalog.json`](workload-catalog.json): machineleesbare evidence snapshot van bestaande CI-jobs.
- [`workload-catalog.schema.json`](workload-catalog.schema.json): versioned schema voor de catalogusvorm (`ci03-o1-o3/v2` met canonieke repo- en tree-provenance).
- [`workload-sample.json`](workload-sample.json): klein sample-manifest dat tegen hetzelfde schema valideert.
- [`workload-fit-review.md`](workload-fit-review.md): O3 fitreview, go/no-go conclusie en beperkingen.

Deze artifacten zijn shadow/parity-input. Ze voeren geen cutover uit en muteren geen productie, hosts, secrets, DNS of Cloudflare.
