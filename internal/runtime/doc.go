// Package runtime owns workload execution adapters.
//
// Subpackage boundaries:
//   - internal/runtime/cache: host-local trust-tiered cache manager with
//     per-tier LRU eviction and nofollow metadata, re-exported at the root facade.
//   - Planned extractions behind root facades: cgroup, moby, sandbox, artifacts.
package runtime
