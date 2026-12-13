# OpenAPI contracts

Edit the source in api/openapi and regenerate via `go generate ./internal/httpapi/...`. Review generated changes with the source. Run `make verify-openapi` on the committed candidate to lint the contracts and detect generated drift, including staged and untracked output. The target checks structure. Use race tests for handlers and the cumulative cluster gate for live integration.
