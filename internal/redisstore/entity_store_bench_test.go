package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type writeCountingConn struct {
	net.Conn
	writes *atomic.Int64
}

func (c *writeCountingConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

func BenchmarkEntityStoreScanPage(b *testing.B) {
	const pageSize = 100
	f := newFakeServer(b)
	var rpcWrites atomic.Int64
	client := redis.NewClient(&redis.Options{
		Addr:            f.addr,
		Protocol:        2,
		DisableIdentity: true,
		Dialer: func(ctx context.Context, network, addr string) (net.Conn, error) {
			var d net.Dialer
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			return &writeCountingConn{Conn: conn, writes: &rpcWrites}, nil
		},
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	b.Cleanup(func() { _ = client.Close() })

	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for i := 0; i < pageSize; i++ {
		dest := domain.WebhookDestination{
			Envelope: domain.Envelope{
				ID:            fmt.Sprintf("sub_01ARZ3NDEKTSV4RRFFQ69G%04d", i),
				SchemaVersion: domain.SchemaV1,
				Revision:      1,
				CreatedAt:     now,
				UpdatedAt:     now,
			},
			Endpoint:   fmt.Sprintf("https://hook-%d.example/events", i),
			SecretRefs: []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"},
			EventTypes: []string{"job.completed"},
		}
		raw, err := json.Marshal(dest)
		if err != nil {
			b.Fatal(err)
		}
		if err := store.Create(ctx, domain.KindWebhookDestination, raw); err != nil {
			b.Fatal(err)
		}
	}

	// Warm connection pool before measuring.
	items, _, err := store.Scan(ctx, domain.KindWebhookDestination, "", pageSize)
	if err != nil || len(items) != pageSize {
		b.Fatalf("warmup Scan len=%d err=%v", len(items), err)
	}

	rpcWrites.Store(0)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, _, err := store.Scan(ctx, domain.KindWebhookDestination, "", pageSize)
		if err != nil || len(got) != pageSize {
			b.Fatalf("Scan len=%d err=%v", len(got), err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(rpcWrites.Load())/float64(b.N), "rpcs/op")
}
