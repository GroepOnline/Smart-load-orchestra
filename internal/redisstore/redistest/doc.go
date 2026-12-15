// Package redistest provides an in-process RESP2 server and Go mirrors for
// every embedded Lua script in internal/redisstore. It is strictly a test
// harness for internal/redisstore and downstream test suites and must not be
// imported by non-test production code.
package redistest
