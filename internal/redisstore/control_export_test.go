package redisstore

import (
	"sync/atomic"
	"testing"
)

// StartFakeServerForTest starts an in-process fakeServer for external package
// end-to-end tests and returns its TCP address.
func StartFakeServerForTest(t *testing.T) string {
	t.Helper()
	return newFakeServer(t).addr
}

// TrackFakeServerWritesForTest starts a fakeServer and returns its address plus
// an atomic counter incremented on every mutating RESP2 command.
func TrackFakeServerWritesForTest(t *testing.T) (addr string, writes *atomic.Int64) {
	t.Helper()
	f := newFakeServer(t)
	var count atomic.Int64
	f.mu.Lock()
	f.onCommand = func(args []string) {
		switch args[0] {
		case "SET", "DEL", "HSET", "HDEL", "HINCRBY", "ZADD", "ZREM", "EVALSHA", "EVAL", "PEXPIRE":
			count.Add(1)
		}
	}
	f.mu.Unlock()
	return f.addr, &count
}

// TrackFakeServerCommandsForTest starts a fakeServer and returns its address
// plus an atomic counter incremented on every RESP2 command received.
func TrackFakeServerCommandsForTest(tb testing.TB) (addr string, commands *atomic.Int64) {
	tb.Helper()
	f := newFakeServerTB(tb)
	var count atomic.Int64
	f.mu.Lock()
	f.onCommand = func(_ []string) {
		count.Add(1)
	}
	f.mu.Unlock()
	return f.addr, &count
}
