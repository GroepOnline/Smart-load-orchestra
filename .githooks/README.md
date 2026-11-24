# Git Hooks (`.githooks/`)

Enable these local repo hooks once per clone:

```bash
git config core.hooksPath .githooks
chmod +x .githooks/pre-commit .githooks/pre-push
```

- **`pre-commit`**: blocks direct commits to `main`, enforces `AGENTS.md <= 12 KiB`, checks `gofmt` on staged Go files, and blocks banned imports or bare `//nolint`.
- **`pre-push`**: runs `go vet ./...` and `CGO_ENABLED=1 go test -race -count=1 ./tests/...` before pushing.
- Emergency bypass: `SKIP_HOOKS=1 git commit ...` (CI `make verify` remains mandatory).
