package redisstore

import (
	"errors"
	"strconv"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestKeyBuildersSingleSlot(t *testing.T) {
	keys := []string{}
	var err error
	add := func(k string, e error) {
		if e != nil {
			t.Fatal(e)
		}
		keys = append(keys, k)
	}
	add(PoolBase("p1"))
	add(PoolCtrKey("p1"))
	add(PoolSystemKey("p1", "s1"))
	add(PoolSystemOffersKey("p1", "s1"))
	add(PoolAttemptKey("p1", "a1"))
	add(PoolAttemptArtifactsKey("p1", "a1"))
	add(PoolLeasesKey("p1"))
	add(PoolBudgetActionsKey("p1"))
	add(PoolCancelActionsKey("p1"))
	add(BudgetBase("b1"))
	add(BudgetKey("b1"))
	add(BudgetReservationsKey("b1"))
	add(BudgetReservationExpiryKey("b1"))
	add(BudgetActiveExpiryKey("b1"))
	add(BudgetSettledKey("b1"))
	add(BudgetSettledIndexKey("b1"))
	add(TenantKey("t1"))
	add(EventStreamKey(7))
	add(LogKey("l1"))
	_ = err

	poolKeys := keys[:9]
	for _, k := range poolKeys {
		if HashTag(k) != "pool:p1" {
			t.Fatalf("%s tag=%q", k, HashTag(k))
		}
		if !SameSlot(k, keys[0]) {
			t.Fatalf("%s not in pool slot", k)
		}
	}
	for _, k := range keys[9:16] {
		if HashTag(k) != "bud:b1" || !SameSlot(k, keys[9]) {
			t.Fatalf("%s not in bud slot", k)
		}
	}
	if HashTag("{ev:7}:x") != "ev:7" {
		t.Fatalf("ev tag=%q", HashTag("{ev:7}:x"))
	}
}

func TestKeyBuilderValidation(t *testing.T) {
	for _, id := range []string{"", "a{b", "a}b"} {
		if _, err := PoolBase(id); !errors.Is(err, ErrKey) {
			t.Fatalf("id=%q err=%v, want ErrKey", id, err)
		}
		if _, err := PoolSystemKey("p", id); !errors.Is(err, ErrKey) {
			t.Fatalf("sys id=%q err=%v", id, err)
		}
		if _, err := PoolSystemOffersKey("p", id); !errors.Is(err, ErrKey) {
			t.Fatalf("sys offers id=%q err=%v", id, err)
		}
		if _, err := PoolSystemOffersKey(id, "s1"); !errors.Is(err, ErrKey) {
			t.Fatalf("pool offers id=%q err=%v", id, err)
		}
		if _, err := PoolAttemptArtifactsKey("p", id); !errors.Is(err, ErrKey) {
			t.Fatalf("attempt artifacts id=%q err=%v", id, err)
		}
		if _, err := PoolAttemptArtifactsKey(id, "a1"); !errors.Is(err, ErrKey) {
			t.Fatalf("pool attempt artifacts id=%q err=%v", id, err)
		}
		if _, err := TenantKey(id); !errors.Is(err, ErrKey) {
			t.Fatalf("tenant id=%q err=%v", id, err)
		}
		for name, build := range map[string]func(string) (string, error){
			"pool leases":               PoolLeasesKey,
			"pool cancel actions":       PoolCancelActionsKey,
			"budget reservations":       BudgetReservationsKey,
			"budget reservation expiry": BudgetReservationExpiryKey,
			"budget active expiry":      BudgetActiveExpiryKey,
			"budget settled":            BudgetSettledKey,
			"budget settled index":      BudgetSettledIndexKey,
		} {
			if _, err := build(id); !errors.Is(err, ErrKey) {
				t.Fatalf("%s id=%q err=%v, want ErrKey", name, id, err)
			}
		}
	}
	if _, err := EventStreamKey(-1); !errors.Is(err, ErrKey) {
		t.Fatalf("shard -1 err=%v", err)
	}
	if _, err := OutboxStreamKey(-1); !errors.Is(err, ErrKey) {
		t.Fatalf("outbox stream shard -1 err=%v", err)
	}
	for _, id := range []string{"", "sub{1", "sub}1"} {
		if _, err := DeadLetterKey(id); !errors.Is(err, ErrKey) {
			t.Fatalf("dlq id=%q err=%v, want ErrKey", id, err)
		}
		if _, err := DeadLetterIndexKey(id); !errors.Is(err, ErrKey) {
			t.Fatalf("dlq index id=%q err=%v, want ErrKey", id, err)
		}
		if _, err := DeadLetterIndexReadyKey(id); !errors.Is(err, ErrKey) {
			t.Fatalf("dlq index ready id=%q err=%v, want ErrKey", id, err)
		}
	}
	dlqKey, err := DeadLetterKey("sub_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil || dlqKey != "{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FAV}" || HashTag(dlqKey) != "dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
		t.Fatalf("dlqKey=%q err=%v", dlqKey, err)
	}
	dlqIdxKey, err := DeadLetterIndexKey("sub_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil || dlqIdxKey != "{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FAV}:idx" || !SameSlot(dlqKey, dlqIdxKey) {
		t.Fatalf("dlqIdxKey=%q err=%v, want same slot as %q", dlqIdxKey, err, dlqKey)
	}
	dlqReadyKey, err := DeadLetterIndexReadyKey("sub_01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil || dlqReadyKey != "{dlq:sub_01ARZ3NDEKTSV4RRFFQ69G5FAV}:idx:ready" || !SameSlot(dlqKey, dlqReadyKey) {
		t.Fatalf("dlqReadyKey=%q err=%v, want same slot as %q", dlqReadyKey, err, dlqKey)
	}
	streamKey, err := OutboxStreamKey(3)
	if err != nil || streamKey != "{ev:3}:stream" {
		t.Fatalf("streamKey=%q err=%v", streamKey, err)
	}
	itemsKey, err := OutboxItemsKey(3)
	if err != nil || !SameSlot(streamKey, itemsKey) {
		t.Fatalf("streamKey %q not in same slot as %q (err=%v)", streamKey, itemsKey, err)
	}
	metaKey, err := OutboxStreamMetaKey(3)
	if err != nil || metaKey != "{ev:3}:stream_meta" || !SameSlot(streamKey, metaKey) {
		t.Fatalf("metaKey=%q err=%v, want same slot as %q", metaKey, err, streamKey)
	}
}

// EventStreamKey enforces the domain event-shard bounds [domain.EventShardMin, domain.EventShardMax].
func TestEventStreamKeyShardRange(t *testing.T) {
	for n := domain.EventShardMin; n <= domain.EventShardMax; n++ {
		k, err := EventStreamKey(n)
		if err != nil || HashTag(k) != "ev:"+strconv.Itoa(n) {
			t.Fatalf("shard %d: key=%q err=%v", n, k, err)
		}
	}
	for _, n := range []int{domain.EventShardMin - 1, -1 << 20, domain.EventShardMax + 1, 1 << 20} {
		if _, err := EventStreamKey(n); !errors.Is(err, ErrKey) {
			t.Fatalf("shard %d err=%v, want ErrKey", n, err)
		}
	}
}

func TestAssertSameSlot(t *testing.T) {
	ctr, _ := PoolCtrKey("p1")
	att, _ := PoolAttemptKey("p1", "a1")
	other, _ := PoolCtrKey("p2")
	if Slot(ctr) == Slot(other) {
		t.Fatal("fixture keys share a slot; pick different pool ids")
	}
	for _, keys := range [][]string{{ctr}, {ctr, att}} {
		if err := AssertSameSlot(keys); err != nil {
			t.Fatalf("keys %v: %v", keys, err)
		}
	}
	for _, keys := range [][]string{nil, {}, {ctr, other}, {ctr, att, other}} {
		if err := AssertSameSlot(keys); !errors.Is(err, ErrKey) {
			t.Fatalf("keys %v err=%v, want ErrKey", keys, err)
		}
	}
}

func TestHashTag(t *testing.T) {
	for in, want := range map[string]string{
		"plain":           "plain",
		"{pool:p1}:att:a": "pool:p1",
		"{pool:p1}":       "pool:p1",
		"{}:x":            "{}:x",
		"{a":              "{a",
		"pre{tag}post":    "tag",
		"{a}x{b}":         "a",
	} {
		if got := HashTag(in); got != want {
			t.Fatalf("HashTag(%q)=%q, want %q", in, got, want)
		}
	}
}

func TestSlotKAT(t *testing.T) {
	// crc16/XMODEM("123456789") = 0x31C3 = 12739; slot is crc mod 16384.
	if got := Slot("123456789"); got != 12739 {
		t.Fatalf("Slot(123456789)=%d, want 12739", got)
	}
	a := Slot("{pool:p1}:att:a")
	b := Slot("{pool:p1}:ctr")
	if a != b {
		t.Fatalf("same-tag slots differ: %d vs %d", a, b)
	}
	if Slot("{a}x") != Slot("{a}y") {
		t.Fatal("same tag different slot")
	}
}
