// Package redisstore owns store adapters.
//
// Subpackage boundaries:
//   - internal/redisstore/pushfabric: Valkey Pub/Sub (SPUBLISH/SSUBSCRIBE with
//     fallback) and in-memory push fabric, re-exported at the root facade.
//   - Planned extractions behind root facades: indexes, backlog, retention,
//     luascripts.
package redisstore
