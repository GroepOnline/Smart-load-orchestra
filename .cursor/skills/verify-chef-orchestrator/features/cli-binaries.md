# CLI binaries

The smoke script builds with `CGO_ENABLED=0 go build -o "$BIN_DIR" ./cmd/...` in a fresh directory. The make build target only checks compilation. Inspect the server stamp with `go version -m "$BIN_DIR/chef-server"` and compare vcs.revision to HEAD and GOARCH to the native host.

With CHEF_LISTEN_ADDR unset, the server validates its default planes and exits successfully. A bare chef-runner requires an action and exits 2. A bare chef-bridge or chef-cli prints usage and exits 1. Run `CGO_ENABLED=1 go test -race -count=1 ./cmd/...` for command behavior, including CLI bootstrap and bridge input handling.
