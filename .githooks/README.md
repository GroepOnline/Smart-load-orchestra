# Git Hooks (`.githooks/`)

Enable these local repo hooks once per clone:

```bash
git config core.hooksPath .githooks
```

Both hooks are already executable in the repository (mode `100755`); after cloning no extra `chmod` is needed.

- **`pre-commit`**: blocks direct commits to `main`, enforces `AGENTS.md <= 12 KiB` on the staged file, checks `gofmt` on the staged content of non-generated Go files (tests included; fails closed when `gofmt` is missing, cannot parse a file, or the staged file list cannot be read), and blocks banned imports, bare `//nolint`, or hardcoded secret patterns. Works with bash 3.2 or newer.
- **`pre-push`**: blocks direct pushes to `refs/heads/main`, then runs `go vet ./...` and `CGO_ENABLED=1 go test -race -count=1 ./tests/...` before pushing.
- Emergency bypass: `SKIP_HOOKS=1 git commit ...` (CI `make verify` remains mandatory).
