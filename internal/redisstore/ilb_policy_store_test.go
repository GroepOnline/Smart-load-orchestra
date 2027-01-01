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
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestILBPolicyKeysSameSlotAndValidation(t *testing.T) {
	digest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cKey, err := ILBPolicyCountersKey(digest, 0)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey(0): %v", err)
	}
	if cKey != "{tenant:ctl-ilb-policy}:shadow:"+digest {
		t.Fatalf("ILBPolicyCountersKey(0) = %q, want canonical :shadow:<digest>", cKey)
	}
	eKey, err := ILBPolicyCountersKey(digest, 4)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey(4): %v", err)
	}
	if eKey != "{tenant:ctl-ilb-policy}:shadow:"+digest+":e4" {
		t.Fatalf("ILBPolicyCountersKey(4) = %q, want canonical :shadow:<digest>:e4", eKey)
	}
	if ILBPolicyRevisionChannel() != "{tenant:ctl-ilb-policy}:rev" {
		t.Fatalf("ILBPolicyRevisionChannel = %q, want canonical :rev", ILBPolicyRevisionChannel())
	}
	if err := AssertSameSlot([]string{ILBPolicyStateKey(), ILBPolicyIndexKey(), cKey, eKey, ILBPolicyRevisionChannel()}); err != nil {
		t.Fatalf("ILB policy keys must share one hash slot: %v", err)
	}
	if _, err := ILBPolicyCountersKey(digest, -1); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey for negative epoch, got %v", err)
	}
	for _, bad := range []string{"", "bad:digest", "bad{tag}", "space digest"} {
		if _, err := ILBPolicyCountersKey(bad, 1); !errors.Is(err, ErrKey) {
			t.Fatalf("expected ErrKey for %q, got %v", bad, err)
		}
	}
}

func TestILBPolicyStateCRUDAndCAS(t *testing.T) {
	env := newControlTestEnv(t, 16)
	es := env.entities
	ctx := context.Background()

	if _, _, err := es.LoadILBPolicyState(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound before create, got %v", err)
	}
	raw1 := json.RawMessage(`{"policy_revision":2,"active_digest":"aaa"}`)
	if err := es.CreateILBPolicyState(ctx, raw1); err != nil {
		t.Fatalf("CreateILBPolicyState: %v", err)
	}
	if err := es.CreateILBPolicyState(ctx, raw1); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("expected ErrAlreadyExists on duplicate create, got %v", err)
	}
	got, rev, err := es.LoadILBPolicyState(ctx)
	if err != nil || rev != 1 || string(got) != string(raw1) {
		t.Fatalf("LoadILBPolicyState = (%s, %d, %v)", got, rev, err)
	}
	if _, err := es.SaveILBPolicyState(ctx, raw1, 0); !errors.Is(err, ErrPreconditionRequired) {
		t.Fatalf("expected ErrPreconditionRequired for ifMatch=0, got %v", err)
	}
	raw2 := json.RawMessage(`{"policy_revision":3,"active_digest":"bbb"}`)
	if _, err := es.SaveILBPolicyState(ctx, raw2, 99); !errors.Is(err, ErrRevisionMismatch) {
		t.Fatalf("expected ErrRevisionMismatch for stale ifMatch, got %v", err)
	}
	newRev, err := es.SaveILBPolicyState(ctx, raw2, 1)
	if err != nil || newRev != 2 {
		t.Fatalf("SaveILBPolicyState = (%d, %v), want (2, nil)", newRev, err)
	}
	got2, rev2, err := es.LoadILBPolicyState(ctx)
	if err != nil || rev2 != 2 || string(got2) != string(raw2) {
		t.Fatalf("LoadILBPolicyState after save = (%s, %d, %v)", got2, rev2, err)
	}
}

func TestILBCountersIncrAndLoad(t *testing.T) {
	env := newControlTestEnv(t, 16)
	es := env.entities
	ctx := context.Background()
	digest := "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

	empty, err := es.LoadILBCounters(ctx, digest, 1)
	if err != nil || len(empty) != 0 {
		t.Fatalf("initial LoadILBCounters = (%v, %v)", empty, err)
	}
	if err := es.IncrILBCounters(ctx, digest, 1, nil); err != nil {
		t.Fatalf("nil IncrILBCounters: %v", err)
	}
	if err := es.IncrILBCounters(ctx, digest, 1, map[string]int64{
		"shadow_observations": 3,
		"shadow_divergences":  1,
		"zero_ignored":        0,
	}); err != nil {
		t.Fatalf("IncrILBCounters 1: %v", err)
	}
	if err := es.IncrILBCounters(ctx, digest, 1, map[string]int64{
		"shadow_observations": 2,
		"canary_errors":       1,
	}); err != nil {
		t.Fatalf("IncrILBCounters 2: %v", err)
	}
	got, err := es.LoadILBCounters(ctx, digest, 1)
	if err != nil {
		t.Fatalf("LoadILBCounters: %v", err)
	}
	if got["shadow_observations"] != 5 || got["shadow_divergences"] != 1 || got["canary_errors"] != 1 {
		t.Fatalf("unexpected counters: %+v", got)
	}
	// A new rollout epoch for the same digest must start with zero counters.
	epoch2, err := es.LoadILBCounters(ctx, digest, 2)
	if err != nil || len(epoch2) != 0 {
		t.Fatalf("expected empty counters for epoch 2, got (%v, %v)", epoch2, err)
	}
	if err := IncrILBCounters(ctx, es.pin, digest, 2, map[string]int64{"canary_exec_completed": 1}); err != nil {
		t.Fatalf("package-level IncrILBCounters: %v", err)
	}
	epoch2, err = es.LoadILBCounters(ctx, digest, 2)
	if err != nil || epoch2["canary_exec_completed"] != 1 || epoch2["canary_errors"] != 0 {
		t.Fatalf("unexpected epoch 2 counters: %+v err=%v", epoch2, err)
	}
	if err := es.IncrILBCounters(ctx, "bad:digest", 1, map[string]int64{"a": 1}); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey on invalid digest incr, got %v", err)
	}
	if _, err := es.LoadILBCounters(ctx, "bad:digest", 1); !errors.Is(err, ErrKey) {
		t.Fatalf("expected ErrKey on invalid digest load, got %v", err)
	}
	if err := es.PublishILBPolicyUpdate(ctx, `{"policy_revision":2}`); err != nil {
		// Fake RESP server in unit tests does not implement PUBLISH; verify wrapped error.
		t.Logf("PublishILBPolicyUpdate returned expected fake-server error: %v", err)
	}
	if ch, closer, err := es.SubscribeILBPolicyUpdates(ctx); err == nil {
		_ = closer()
		_ = ch
	}
}

type failingILBPin struct {
	SlotClientProvider
	err error
}

func (f failingILBPin) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return nil, f.err
}

type nonPubSubCmdable struct {
	redis.Cmdable
}

type nonPubSubILBPin struct {
	SlotClientProvider
}

func (p nonPubSubILBPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return nonPubSubCmdable{Cmdable: c}, nil
}

func TestILBPolicyStoreEdgeCases(t *testing.T) {
	env := newControlTestEnv(t, 16)
	es := env.entities
	ctx := context.Background()
	digest := "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"

	if err := es.IncrILBCounters(ctx, digest, 0, map[string]int64{"": 5, "zero": 0}); err != nil {
		t.Fatalf("all-noop IncrILBCounters: %v", err)
	}
	key, err := ILBPolicyCountersKey(digest, 0)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey: %v", err)
	}
	c, err := es.pin.Cmdable(ctx, key)
	if err != nil {
		t.Fatalf("Cmdable: %v", err)
	}
	if err := c.HSet(ctx, key, "valid", "7", "corrupt", "not-an-int").Err(); err != nil {
		t.Fatalf("HSet: %v", err)
	}
	got, err := es.LoadILBCounters(ctx, digest, 0)
	if err != nil {
		t.Fatalf("LoadILBCounters: %v", err)
	}
	if got["valid"] != 7 {
		t.Fatalf("got[valid] = %d, want 7", got["valid"])
	}
	if _, exists := got["corrupt"]; exists {
		t.Fatalf("expected non-integer field to be skipped, got %+v", got)
	}

	errSlotUnavailable := errors.New("slot unavailable")
	failStore, err := NewEntityStore(failingILBPin{SlotClientProvider: es.pin, err: errSlotUnavailable}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(fail): %v", err)
	}
	if err := failStore.IncrILBCounters(ctx, digest, 0, map[string]int64{"a": 1}); !errors.Is(err, errSlotUnavailable) {
		t.Fatalf("IncrILBCounters err = %v, want %v", err, errSlotUnavailable)
	}
	if _, err := failStore.LoadILBCounters(ctx, digest, 0); !errors.Is(err, errSlotUnavailable) {
		t.Fatalf("LoadILBCounters err = %v, want %v", err, errSlotUnavailable)
	}
	if err := failStore.PublishILBPolicyUpdate(ctx, "rev"); !errors.Is(err, errSlotUnavailable) {
		t.Fatalf("PublishILBPolicyUpdate err = %v, want %v", err, errSlotUnavailable)
	}
	if _, _, err := failStore.SubscribeILBPolicyUpdates(ctx); !errors.Is(err, errSlotUnavailable) {
		t.Fatalf("SubscribeILBPolicyUpdates err = %v, want %v", err, errSlotUnavailable)
	}

	noPSStore, err := NewEntityStore(nonPubSubILBPin{SlotClientProvider: es.pin}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore(noPS): %v", err)
	}
	if _, _, err := noPSStore.SubscribeILBPolicyUpdates(ctx); err == nil {
		t.Fatal("expected error when client does not support Pub/Sub")
	}
}

type staticCmdablePin struct {
	SlotClientProvider
	client *redis.Client
}

func (p staticCmdablePin) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return p.client, nil
}

func readRESPArgs(r *bufio.Reader) ([]string, error) {
	hdr, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(hdr, "*")))
	if err != nil || n <= 0 {
		return nil, fmt.Errorf("bad resp array header %q", hdr)
	}
	args := make([]string, 0, n)
	for range n {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(lenLine, "$")))
		if err != nil || sz < 0 {
			return nil, fmt.Errorf("bad resp bulk header %q", lenLine)
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func TestILBPolicyPubSubRoundTrip(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	chName := ILBPolicyRevisionChannel()
	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					args, readErr := readRESPArgs(r)
					if readErr != nil || len(args) == 0 {
						return
					}
					switch strings.ToUpper(args[0]) {
					case "HELLO":
						_, _ = fmt.Fprint(c, "-ERR unknown command\r\n")
					case "CLIENT":
						_, _ = fmt.Fprint(c, "+OK\r\n")
					case "PING":
						_, _ = fmt.Fprint(c, "+PONG\r\n")
					case "PUBLISH":
						_, _ = fmt.Fprint(c, ":1\r\n")
					case "SUBSCRIBE":
						_, _ = fmt.Fprintf(c, "*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(chName), chName)
						_, _ = fmt.Fprintf(c, "*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$4\r\nrev2\r\n", len(chName), chName)
						time.Sleep(100 * time.Millisecond)
						return
					default:
						_, _ = fmt.Fprint(c, "+OK\r\n")
					}
				}
			}(conn)
		}
	}()

	env := newControlTestEnv(t, 16)
	rc := redis.NewClient(&redis.Options{
		Addr:            ln.Addr().String(),
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      0,
	})
	t.Cleanup(func() { _ = rc.Close() })

	psStore, err := NewEntityStore(staticCmdablePin{SlotClientProvider: env.entities.pin, client: rc}, env.clock, Pin{})
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := psStore.PublishILBPolicyUpdate(ctx, "rev2"); err != nil {
		t.Fatalf("PublishILBPolicyUpdate: %v", err)
	}
	msgCh, closeFn, err := psStore.SubscribeILBPolicyUpdates(ctx)
	if err != nil {
		t.Fatalf("SubscribeILBPolicyUpdates: %v", err)
	}
	defer func() { _ = closeFn() }()

	select {
	case got := <-msgCh:
		if got != "rev2" {
			t.Fatalf("got Pub/Sub payload %q, want rev2", got)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for Pub/Sub message")
	}
	cancel()
}
