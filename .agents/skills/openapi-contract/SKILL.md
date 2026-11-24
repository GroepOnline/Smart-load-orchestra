---
name: openapi-contract
description: Update the three OpenAPI contracts and verify generated Go stubs.
---

Keep the contracts at 3.1.2 and entity schemas at Draft 2020-12. Update the source YAML/JSON before running `go generate ./internal/httpapi/...`. Review the full diff and run `make verify-openapi` against the clean candidate. Keep Node JWT local and use `online` for System admission. Do not edit generated Go by hand.
