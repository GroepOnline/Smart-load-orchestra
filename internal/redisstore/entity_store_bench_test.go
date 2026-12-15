package redisstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type rpcCountHook struct {
	rpcs atomic.Int64
}

func (h *rpcCountHook) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		return next(ctx, network, addr)
	}
}

func (h *rpcCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		switch cmd.Name() {
		case "hello", "client":
		default:
			h.rpcs.Add(1)
		}
		return next(ctx, cmd)
	}
}

func (h *rpcCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if cmd.Name() != "hello" && cmd.Name() != "client" {
				h.rpcs.Add(1)
				break
			}
		}
		return next(ctx, cmds)
	}
}

func BenchmarkEntityStoreScanPage(b *testing.B) {
	f := newFakeServer(b)
	client := newClient(b, f.addr)
	hook := &rpcCountHook{}
	client.AddHook(hook)
	store, err := NewEntityStore(NewStandalonePin(client), newTestClock(), Pin{})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	const pageLimit = 100
	for i := range pageLimit {
		raw := json.RawMessage(fmt.Sprintf(`{"id":"sub_%026d","revision":1,"endpoint":"https://example.test/%d"}`, i, i))
		if err := store.Create(ctx, domain.KindWebhookDestination, raw); err != nil {
			b.Fatal(err)
		}
	}

	hook.rpcs.Store(0)
	b.ResetTimer()
	for range b.N {
		items, next, err := store.Scan(ctx, domain.KindWebhookDestination, "", pageLimit)
		if err != nil {
			b.Fatal(err)
		}
		if len(items) != pageLimit || next != "" {
			b.Fatalf("len=%d next=%q", len(items), next)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(hook.rpcs.Load())/float64(b.N), "rpcs/op")
}
