package redisstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestClusterPinRejectsUnmeetableLocalBeforeWrite(t *testing.T) {
	ctx := context.Background()
	pin := Pin{Local: 2, Timeout: time.Second}
	r := &countingResolver{}
	key, _ := PoolCtrKey("p1")
	if _, err := (&ClusterPin{resolver: r}).Run(ctx, ClaimAttempt, []string{key}, nil, pin); !errors.Is(err, ErrPinConfig) {
		t.Fatalf("err=%v, want ErrPinConfig", err)
	}
	if r.calls != 0 {
		t.Fatalf("MasterForKey called %d times before pin validation", r.calls)
	}
}

func TestClusterPinResolverError(t *testing.T) {
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	_, err := pin.Run(context.Background(), ClaimAttempt, []string{"{p}:k"}, nil, Pin{})
	if err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("err=%v", err)
	}
}

func TestClusterPinRejectsMixedSlots(t *testing.T) {
	ctx := context.Background()
	a, _ := PoolCtrKey("p1")
	b, _ := PoolCtrKey("p2")
	if SameSlot(a, b) {
		t.Fatal("fixture keys share a slot")
	}
	r := &countingResolver{}
	pin := &ClusterPin{resolver: r}
	_, err := pin.Run(ctx, ClaimAttempt, []string{a, b}, nil, Pin{})
	if !errors.Is(err, ErrKey) {
		t.Fatalf("err=%v, want ErrKey", err)
	}
	if r.calls != 0 {
		t.Fatalf("MasterForKey called %d times before slot preflight", r.calls)
	}
}

func TestClusterPinRangeByScoreResolverError(t *testing.T) {
	leases, _ := PoolLeasesKey("p1")
	pin := &ClusterPin{resolver: stubResolver{err: errors.New("no slots")}}
	if _, err := pin.RangeByScore(context.Background(), leases, 1, 1); err == nil || !strings.Contains(err.Error(), "resolve master") {
		t.Fatalf("cluster resolver err=%v", err)
	}
}

func TestClusterPinCmdableResolverError(t *testing.T) {
	ctx := context.Background()
	k1, err := PoolCtrKey("p1")
	if err != nil {
		t.Fatal(err)
	}
	cpErr := &ClusterPin{resolver: stubResolver{err: errors.New("down")}}
	if _, err := cpErr.Cmdable(ctx, ""); !errors.Is(err, ErrKey) {
		t.Fatalf("empty key cluster Cmdable err=%v", err)
	}
	if _, err := cpErr.Cmdable(ctx, k1); err == nil {
		t.Fatal("expected resolver error")
	}
}

type countingResolver struct{ calls int }

func (r *countingResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	r.calls++
	return nil, errors.New("unexpected resolve")
}

type stubResolver struct{ err error }

func (r stubResolver) MasterForKey(context.Context, string) (*redis.Client, error) {
	return nil, r.err
}
