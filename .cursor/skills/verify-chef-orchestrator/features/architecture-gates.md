# Architecture and CI checks

Run `make verify` with VERIFY_PROFILE unset. Read GNUmakefile for the current gate list and tools/verify-cluster-profile.sh for cumulative integration coverage. Docker must support testcontainers. Keep cgo enabled for race tests.

The aggregate verify job requires native verification and cluster integration on both amd64 and arm64. Check each job's actual runner and tested SHA. Fork PRs use disposable hosted VMs. If hosted capacity is unavailable, report the missing check. Never redirect a fork to a persistent listener. Repository YAML cannot enforce organization runner access against edits to the workflow itself.

Coverage thresholds remain mandatory even when report publication fails. Release evidence is governed separately by .github/workflows/release.yml.
