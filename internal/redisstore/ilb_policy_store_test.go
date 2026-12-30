package redisstore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestILBPolicyKeysSameSlotAndValidation(t *testing.T) {
	digest := strings.Repeat("a", 64)
	counterKey, err := ILBShadowCountersKey(digest)
	if err != nil {
		t.Fatalf("ILBShadowCountersKey: %v", err)
	}
	if !SameSlot(ILBPolicyStateKey(), ILBPolicyIndexKey()) {
		t.Fatal("ILBPolicyStateKey and ILBPolicyIndexKey must share a hash slot")
	}
	if !SameSlot(ILBPolicyStateKey(), counterKey) {
		t.Fatalf("ILBPolicyStateKey %q and counter key %q must share a hash slot", ILBPolicyStateKey(), counterKey)
	}
	if !SameSlot(ILBPolicyStateKey(), ILBPolicyRevisionChannel()) {
		t.Fatalf("ILBPolicyStateKey %q and channel %q must share a hash slot", ILBPolicyStateKey(), ILBPolicyRevisionChannel())
	}
	for _, bad := range []string{"", "short", strings.Repeat("A", 64), strings.Repeat("g", 64)} {
		if _, err := ILBShadowCountersKey(bad); !errors.Is(err, ErrKey) {
			t.Fatalf("ILBShadowCountersKey(%q) err=%v, want ErrKey", bad, err)
		}
	}
}

func TestILBPolicyStateAndShadowCountersRoundTrip(t *testing.T) {
	f := newFakeServer(t)
	client := redis.NewClient(&redis.Options{Addr: f.addr})
	t.Cleanup(func() { _ = client.Close() })

	entities, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, _, err := entities.LoadILBPolicyState(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial LoadILBPolicyState err=%v, want ErrNotFound", err)
	}
	doc1 := json.RawMessage(`{"policy_revision":1,"active_digest":"` + strings.Repeat("1", 64) + `"}`)
	if err := entities.CreateILBPolicyState(ctx, doc1); err != nil {
		t.Fatalf("CreateILBPolicyState: %v", err)
	}
	if err := entities.CreateILBPolicyState(ctx, doc1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate CreateILBPolicyState err=%v, want ErrAlreadyExists", err)
	}
	loaded, rev, err := entities.LoadILBPolicyState(ctx)
	if err != nil || rev != 1 || string(loaded) != string(doc1) {
		t.Fatalf("LoadILBPolicyState rev=%d payload=%s err=%v", rev, loaded, err)
	}
	if _, err := entities.SaveILBPolicyState(ctx, doc1, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("SaveILBPolicyState(0) err=%v, want ErrPreconditionRequired", err)
	}
	if _, err := entities.SaveILBPolicyState(ctx, doc1, 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("SaveILBPolicyState(99) err=%v, want ErrRevisionMismatch", err)
	}
	doc2 := json.RawMessage(`{"policy_revision":2,"active_digest":"` + strings.Repeat("2", 64) + `"}`)
	newRev, err := entities.SaveILBPolicyState(ctx, doc2, 1)
	if err != nil || newRev != 2 {
		t.Fatalf("SaveILBPolicyState rev=%d err=%v", newRev, err)
	}

	digest := strings.Repeat("b", 64)
	empty, err := entities.LoadILBShadowCounters(ctx, digest)
	if err != nil || empty != (ILBShadowCounters{}) {
		t.Fatalf("initial LoadILBShadowCounters=%+v err=%v", empty, err)
	}
	if err := entities.IncrILBShadowCounters(ctx, digest, ILBShadowCounterDelta{}); err != nil {
		t.Fatalf("zero-delta IncrILBShadowCounters: %v", err)
	}
	if err := entities.IncrILBShadowCounters(ctx, digest, ILBShadowCounterDelta{
		Observations: 3, Divergences: 1, Errors: 1,
	}); err != nil {
		t.Fatalf("IncrILBShadowCounters #1: %v", err)
	}
	if err := entities.IncrILBShadowCounters(ctx, digest, ILBShadowCounterDelta{
		Observations: 2, Panics: 1, OfflineAssigns: 1, PSIAssigns: 2,
	}); err != nil {
		t.Fatalf("IncrILBShadowCounters #2: %v", err)
	}
	got, err := entities.LoadILBShadowCounters(ctx, digest)
	want := ILBShadowCounters{
		Observations: 5, Divergences: 1, Errors: 1, Panics: 1, OfflineAssigns: 1, PSIAssigns: 2,
	}
	if err != nil || got != want {
		t.Fatalf("LoadILBShadowCounters=%+v want=%+v err=%v", got, want, err)
	}
	if err := entities.ResetILBShadowCounters(ctx, digest); err != nil {
		t.Fatalf("ResetILBShadowCounters: %v", err)
	}
	afterReset, err := entities.LoadILBShadowCounters(ctx, digest)
	if err != nil || afterReset != (ILBShadowCounters{}) {
		t.Fatalf("afterReset=%+v err=%v", afterReset, err)
	}
	if err := entities.PublishILBPolicyRevision(ctx, 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("PublishILBPolicyRevision(0) err=%v, want ErrBadInput", err)
	}
}

type fakePubSubServer struct {
	ln   net.Listener
	mu   sync.Mutex
	subs map[string][]net.Conn
}

func newFakePubSubServer(t *testing.T) *fakePubSubServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakePubSubServer{ln: ln, subs: make(map[string][]net.Conn)}
	go s.acceptLoop()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *fakePubSubServer) acceptLoop() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *fakePubSubServer) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToUpper(args[0]) {
		case "HELLO":
			_, _ = io.WriteString(conn, "-ERR unknown command 'HELLO'\r\n")
		case "CLIENT":
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "PING":
			_, _ = io.WriteString(conn, "+PONG\r\n")
		case "SUBSCRIBE":
			if len(args) < 2 {
				continue
			}
			ch := args[1]
			s.mu.Lock()
			s.subs[ch] = append(s.subs[ch], conn)
			s.mu.Unlock()
			_, _ = fmt.Fprintf(conn, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(ch), ch)
		case "UNSUBSCRIBE":
			ch := ""
			if len(args) >= 2 {
				ch = args[1]
			}
			_, _ = fmt.Fprintf(conn, "*3\r\n$11\r\nunsubscribe\r\n$%d\r\n%s\r\n:0\r\n", len(ch), ch)
		case "PUBLISH":
			if len(args) < 3 {
				_, _ = io.WriteString(conn, ":0\r\n")
				continue
			}
			ch, payload := args[1], args[2]
			s.mu.Lock()
			targets := append([]net.Conn(nil), s.subs[ch]...)
			s.mu.Unlock()
			frame := fmt.Sprintf("*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(ch), ch, len(payload), payload)
			for _, subConn := range targets {
				_, _ = io.WriteString(subConn, frame)
			}
			_, _ = fmt.Fprintf(conn, ":%d\r\n", len(targets))
		default:
			_, _ = io.WriteString(conn, "+OK\r\n")
		}
	}
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("unexpected RESP prefix %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("invalid RESP array len %q", line)
	}
	args := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		sz, err := strconv.Atoi(strings.TrimPrefix(hdr, "$"))
		if err != nil || sz < 0 {
			return nil, fmt.Errorf("invalid RESP bulk len %q", hdr)
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestILBPolicyPubSubPublishAndSubscribe(t *testing.T) {
	srv := newFakePubSubServer(t)
	client := redis.NewClient(&redis.Options{Addr: srv.ln.Addr().String(), Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })

	entities, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{Local: 1, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	revCh, closeSub, err := entities.SubscribeILBPolicyRevisions(ctx)
	if err != nil {
		t.Fatalf("SubscribeILBPolicyRevisions: %v", err)
	}
	defer func() { _ = closeSub() }()

	if err := entities.PublishILBPolicyRevision(ctx, 42); err != nil {
		t.Fatalf("PublishILBPolicyRevision: %v", err)
	}
	select {
	case got := <-revCh:
		if got != 42 {
			t.Fatalf("received revision=%d, want 42", got)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for published ILB policy revision")
	}
}
