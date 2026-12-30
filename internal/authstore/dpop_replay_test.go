package authstore

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

type fakeDPoPRedis struct {
	mu       sync.Mutex
	values   map[string]string
	cmds     [][]string
	setErr   string
	setDelay time.Duration
	ln       net.Listener
}

func newFakeDPoPRedis(t *testing.T) (*fakeDPoPRedis, *redisstore.StandalonePin) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeDPoPRedis{values: map[string]string{}, ln: ln}
	go f.serve()

	client := redis.NewClient(&redis.Options{
		Addr:       ln.Addr().String(),
		MaxRetries: 0,
	})
	pin := redisstore.NewStandalonePin(client)
	t.Cleanup(func() {
		_ = client.Close()
		_ = ln.Close()
	})
	return f, pin
}

func (f *fakeDPoPRedis) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handleConn(conn)
	}
}

func (f *fakeDPoPRedis) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		cmd, err := readTestRESP(r)
		if err != nil || len(cmd) == 0 {
			return
		}
		f.mu.Lock()
		f.cmds = append(f.cmds, cmd)
		delay := f.setDelay
		forcedErr := f.setErr
		f.mu.Unlock()

		switch strings.ToUpper(cmd[0]) {
		case "HELLO", "CLIENT":
			_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
		case "SET":
			if delay > 0 {
				time.Sleep(delay)
			}
			if forcedErr != "" {
				_, _ = conn.Write([]byte("-" + forcedErr + "\r\n"))
				continue
			}
			if len(cmd) < 3 {
				_, _ = conn.Write([]byte("-ERR bad SET\r\n"))
				continue
			}
			nx := false
			for _, arg := range cmd[3:] {
				if strings.EqualFold(arg, "NX") {
					nx = true
				}
			}
			f.mu.Lock()
			_, exists := f.values[cmd[1]]
			if nx && exists {
				f.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			f.values[cmd[1]] = cmd[2]
			f.mu.Unlock()
			_, _ = conn.Write([]byte("+OK\r\n"))
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func readTestRESP(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if !strings.HasPrefix(line, "*") {
		return nil, io.ErrUnexpectedEOF
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(strings.TrimSuffix(hdr, "\n"), "\r")
		if !strings.HasPrefix(hdr, "$") {
			return nil, io.ErrUnexpectedEOF
		}
		size, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:size]))
	}
	return out, nil
}

func TestNewRedisDPoPReplayStoreValidation(t *testing.T) {
	_, pin := newFakeDPoPRedis(t)

	cases := []struct {
		name string
		cfg  RedisDPoPReplayConfig
	}{
		{"nil slots", RedisDPoPReplayConfig{Plane: "control", TTL: time.Second, Timeout: time.Second}},
		{"empty plane", RedisDPoPReplayConfig{Slots: pin, Plane: "", TTL: time.Second, Timeout: time.Second}},
		{"braced plane", RedisDPoPReplayConfig{Slots: pin, Plane: "ctrl{1}", TTL: time.Second, Timeout: time.Second}},
		{"colon plane", RedisDPoPReplayConfig{Slots: pin, Plane: "ctrl:1", TTL: time.Second, Timeout: time.Second}},
		{"zero ttl", RedisDPoPReplayConfig{Slots: pin, Plane: "control", TTL: 0, Timeout: time.Second}},
		{"zero timeout", RedisDPoPReplayConfig{Slots: pin, Plane: "control", TTL: time.Second, Timeout: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewRedisDPoPReplayStore(tc.cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestDPoPReplayKeyFormatAndHashing(t *testing.T) {
	const (
		rawJTI = "secret-jti-raw-value-12345"
		rawJKT = "thumbprint-raw-value-abcde"
	)
	ctrlKey := DPoPReplayKey("control", rawJTI, rawJKT)
	nodeKey := DPoPReplayKey("node", rawJTI, rawJKT)

	if !strings.HasPrefix(ctrlKey, "{dpop:control:") {
		t.Fatalf("control key = %q; want {dpop:control:... prefix", ctrlKey)
	}
	if !strings.HasPrefix(nodeKey, "{dpop:node:") {
		t.Fatalf("node key = %q; want {dpop:node:... prefix", nodeKey)
	}
	if strings.Contains(ctrlKey, rawJTI) || strings.Contains(ctrlKey, rawJKT) {
		t.Fatalf("key %q leaked raw jti or thumbprint", ctrlKey)
	}
	if ctrlKey == nodeKey {
		t.Fatal("control and node planes produced identical replay keys")
	}
	if DPoPReplayKey("control", rawJTI, rawJKT) != ctrlKey {
		t.Fatal("DPoPReplayKey is not deterministic")
	}
}

func TestRedisDPoPReplayStoreCrossReplicaAndPlaneIsolation(t *testing.T) {
	fake, pin := newFakeDPoPRedis(t)

	replicaA, err := NewRedisDPoPReplayStore(RedisDPoPReplayConfig{
		Slots:   pin,
		Plane:   "control",
		TTL:     130 * time.Second,
		Timeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	replicaB, err := NewRedisDPoPReplayStore(RedisDPoPReplayConfig{
		Slots:   pin,
		Plane:   "control",
		TTL:     130 * time.Second,
		Timeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	nodeStore, err := NewRedisDPoPReplayStore(RedisDPoPReplayConfig{
		Slots:   pin,
		Plane:   "node",
		TTL:     130 * time.Second,
		Timeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	const jti = "jti-cross-replica-01"
	const jkt = "jkt-client-01"

	// Replica A accepts fresh proof.
	if outcome, err := replicaA.CheckAndRecord(ctx, jti, jkt); err != nil || outcome != auth.DPoPReplayFresh {
		t.Fatalf("replicaA fresh = (%v, %v); want (auth.DPoPReplayFresh, nil)", outcome, err)
	}
	// Replica B sees the replay immediately via Valkey.
	if outcome, err := replicaB.CheckAndRecord(ctx, jti, jkt); err != nil || outcome != auth.DPoPReplayDuplicate {
		t.Fatalf("replicaB replay = (%v, %v); want (auth.DPoPReplayDuplicate, nil)", outcome, err)
	}
	// Node plane has an isolated namespace and accepts the same tuple.
	if outcome, err := nodeStore.CheckAndRecord(ctx, jti, jkt); err != nil || outcome != auth.DPoPReplayFresh {
		t.Fatalf("nodeStore isolated = (%v, %v); want (auth.DPoPReplayFresh, nil)", outcome, err)
	}

	// Verify no WAITAOF commands were issued and no raw jti/jkt was stored.
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for _, cmd := range fake.cmds {
		if strings.EqualFold(cmd[0], "WAITAOF") {
			t.Fatalf("unexpected WAITAOF command on DPoP replay hot path: %v", cmd)
		}
	}
	for k, v := range fake.values {
		if strings.Contains(k, jti) || strings.Contains(k, jkt) || strings.Contains(v, jti) || strings.Contains(v, jkt) {
			t.Fatalf("Valkey entry (%q -> %q) leaked raw jti or thumbprint", k, v)
		}
	}
}

func TestRedisDPoPReplayStoreTimeoutAndErrors(t *testing.T) {
	fake, pin := newFakeDPoPRedis(t)
	store, err := NewRedisDPoPReplayStore(RedisDPoPReplayConfig{
		Slots:   pin,
		Plane:   "control",
		TTL:     130 * time.Second,
		Timeout: 40 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Nil receiver / nil context / empty inputs fail closed.
	var nilStore *RedisDPoPReplayStore
	if outcome, err := nilStore.CheckAndRecord(context.Background(), "j", "t"); err == nil || outcome != auth.DPoPReplayUnavailable {
		t.Fatalf("nil store = (%v, %v); want (auth.DPoPReplayUnavailable, err)", outcome, err)
	}
	if outcome, err := store.CheckAndRecord(nil, "j", "t"); err == nil || outcome != auth.DPoPReplayUnavailable { //nolint:staticcheck // testing nil context fail-closed guard
		t.Fatalf("nil ctx = (%v, %v); want (auth.DPoPReplayUnavailable, err)", outcome, err)
	}
	if _, err := store.CheckAndRecord(context.Background(), "", "t"); !errors.Is(err, auth.ErrInvalidDPoPProof) {
		t.Fatalf("empty jti err = %v; want auth.ErrInvalidDPoPProof", err)
	}

	// Backend ACL/server error fails closed with auth.DPoPReplayUnavailable.
	fake.mu.Lock()
	fake.setErr = "NOPERM this user has no permissions"
	fake.mu.Unlock()
	if outcome, err := store.CheckAndRecord(context.Background(), "jti-acl", "jkt-acl"); err == nil || outcome != auth.DPoPReplayUnavailable {
		t.Fatalf("ACL error = (%v, %v); want (auth.DPoPReplayUnavailable, err)", outcome, err)
	}

	// Backend timeout fails closed with auth.DPoPReplayUnavailable.
	fake.mu.Lock()
	fake.setErr = ""
	fake.setDelay = 150 * time.Millisecond
	fake.mu.Unlock()
	if outcome, err := store.CheckAndRecord(context.Background(), "jti-slow", "jkt-slow"); err == nil || outcome != auth.DPoPReplayUnavailable {
		t.Fatalf("timeout = (%v, %v); want (auth.DPoPReplayUnavailable, err)", outcome, err)
	}
}
