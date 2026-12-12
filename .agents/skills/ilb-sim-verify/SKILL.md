---
name: ilb-sim-verify
description: Verify deterministic placement, learning and dispatch after scheduler or admission changes.
---

Run `CGO_ENABLED=1 go test -race -count=1 ./internal/ilb ./internal/control`. For focused diagnosis use `go test -count=1 -run '^TestSimulator' ./internal/ilb`.

Compare the decision digests in internal/ilb/sim_test.go on native amd64 and arm64. For divergence, record the seed, first differing step, score, rank and input state. Keep policy in bootstrap data, stable tie-breaks and explicit rounding boundaries. Never refresh expected digests merely to resolve a failing test.

Check profile overrides, capacity fallback, deadline sharing, replay after expiry and budget release in control tests. Run the active cumulative integration gate for atomic pool admission.
