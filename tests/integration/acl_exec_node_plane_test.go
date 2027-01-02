//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

type drainOnlyEntityStore struct {
	*redisstore.EntityStore
}

func (s drainOnlyEntityStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindPool || kind == domain.KindBudget {
		return nil, "", nil
	}
	return s.EntityStore.Scan(ctx, kind, cursor, limit)
}

func mustMarshalEntity(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal entity: %v", err)
	}
	return raw
}

func seedPoolSystemLease(ctx context.Context, t *testing.T, c *redis.ClusterClient, poolID, sysID, attID string, expMs int64, indexPerSystem bool) {
	t.Helper()
	mk := keyMaker(t)
	leasesKey := mk(redisstore.PoolLeasesKey(poolID))
	sysKey := mk(redisstore.PoolSystemKey(poolID, sysID))
	attKey := mk(redisstore.PoolAttemptKey(poolID, attID))
	if err := c.HSet(ctx, sysKey, "status", "draining").Err(); err != nil {
		t.Fatalf("seed pool system status: %v", err)
	}
	if err := c.HSet(ctx, attKey,
		"state", "offered",
		"sys", sysID,
		"job", "job_acl_exec",
		"fence", "1",
		"lease_exp", expMs,
		"revision", "1",
	).Err(); err != nil {
		t.Fatalf("seed attempt hash: %v", err)
	}
	if err := c.ZAdd(ctx, leasesKey, redis.Z{Score: float64(expMs), Member: attID}).Err(); err != nil {
		t.Fatalf("seed pool leases zset: %v", err)
	}
	if indexPerSystem {
		sysLeasesKey := mk(redisstore.PoolSystemLeasesKey(poolID, sysID))
		if err := c.ZAdd(ctx, sysLeasesKey, redis.Z{Score: float64(expMs), Member: attID}).Err(); err != nil {
			t.Fatalf("seed pool sys leases zset: %v", err)
		}
	}
}

func newNodeDrainServiceForACLTest(t *testing.T, clock *integrationClock, execPin *redisstore.ClusterPin, execStore *redisstore.Store, execEntities *redisstore.EntityStore) *nodeapi.Service {
	t.Helper()
	cfg := nodeapi.Config{
		AcceptLeaseTTL:          5 * time.Second,
		RunningLeaseTTL:         30 * time.Second,
		IdempotencyTTL:          time.Minute,
		IdempotencyTenant:       "node-acl-test",
		TicketTTL:               time.Minute,
		TicketTenant:            "node-acl-test",
		ChannelPollInterval:     100 * time.Millisecond,
		SettlementRetryInterval: time.Second,
		SettlementScanPageSize:  32,
		ChannelPageLimit:        64,
		ReaperBatchSize:         32,
		MaxBodyBytes:            64 * 1024,
		MaxLogMessages:          64,
		MaxLogMessageBytes:      4096,
		MaxStoredLogLines:       256,
		LogRetentionTTL:         time.Minute,
		EventShardCount:         1,
		WritePin:                a14Pin(),
	}
	idem, err := redisstore.NewIdempotencyStore(execPin, clock, cfg.WritePin)
	if err != nil {
		t.Fatalf("NewIdempotencyStore: %v", err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatalf("NewULIDGenerator: %v", err)
	}
	tickets, err := wsticket.NewRedisStore(execPin, cfg.TicketTenant, clock)
	if err != nil {
		t.Fatalf("wsticket.NewRedisStore: %v", err)
	}
	outbox, err := redisstore.NewOutboxStore(execPin, clock, cfg.EventShardCount, cfg.WritePin)
	if err != nil {
		t.Fatalf("NewOutboxStore: %v", err)
	}
	deps := nodeapi.Dependencies{
		Entities:    drainOnlyEntityStore{EntityStore: execEntities},
		Outbox:      outbox,
		Store:       execStore,
		Slots:       execPin,
		Idempotency: idem,
		Tickets:     tickets,
		Clock:       clock,
		IDs:         ids,
	}
	svc, err := nodeapi.NewService(cfg, deps)
	if err != nil {
		t.Fatalf("nodeapi NewService: %v", err)
	}
	return svc
}

func requireNoPerm(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s unexpectedly succeeded under acl_exec; want NOPERM", label)
	}
	if !strings.Contains(strings.ToUpper(err.Error()), "NOPERM") {
		t.Fatalf("%s error = %v; want NOPERM", label, err)
	}
}

func runACLExecDrainReapStoreCheck(ctx context.Context, t *testing.T, now time.Time, controlClient *redis.ClusterClient, controlEntities *redisstore.EntityStore, execStore *redisstore.Store) {
	t.Helper()
	futureExp := now.Add(time.Hour).UnixMilli()
	legacyPool := "pool_acl_legacy"
	legacySys := "sys_acl_legacy"
	seedPoolSystemLease(ctx, t, controlClient, legacyPool, legacySys, "att_acl_legacy_1", futureExp, false)
	reapedLegacy, err := execStore.ReapDrainingSystemLeases(ctx, legacyPool, legacySys, 16, a14Pin())
	if err != nil || len(reapedLegacy) != 1 || reapedLegacy[0] != "att_acl_legacy_1" {
		t.Fatalf("legacy ReapDrainingSystemLeases = (%v, %v), want ([att_acl_legacy_1], nil)", reapedLegacy, err)
	}

	indexedPool := "pool_acl_indexed"
	indexedSys := "sys_acl_indexed"
	seedPoolSystemLease(ctx, t, controlClient, indexedPool, indexedSys, "att_acl_indexed_1", futureExp, true)
	if _, err := controlEntities.BackfillPoolSystemLeases(ctx, indexedPool, 64); err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	reapedIndexed, err := execStore.ReapDrainingSystemLeases(ctx, indexedPool, indexedSys, 16, a14Pin())
	if err != nil || len(reapedIndexed) != 1 || reapedIndexed[0] != "att_acl_indexed_1" {
		t.Fatalf("indexed ReapDrainingSystemLeases = (%v, %v), want ([att_acl_indexed_1], nil)", reapedIndexed, err)
	}
}

func runACLExecNodeDrainReaperCheck(ctx context.Context, t *testing.T, clock *integrationClock, controlEntities *redisstore.EntityStore, execPin *redisstore.ClusterPin, execStore *redisstore.Store, execEntities *redisstore.EntityStore) {
	t.Helper()
	now := clock.Now()
	poolID := "pool_acl_reaper"
	drainingSysID := "sys_acl_draining"
	onlineSysID := "sys_acl_online"
	pastDeadline := now.Add(-time.Minute)

	for _, sys := range []domain.System{
		{ID: drainingSysID, PoolID: poolID, Status: domain.SystemDraining, DrainDeadlineAt: &pastDeadline},
		{ID: onlineSysID, PoolID: poolID, Status: domain.SystemOnline},
	} {
		if err := controlEntities.Create(ctx, domain.KindSystem, mustMarshalEntity(t, sys)); err != nil {
			t.Fatalf("create system %s: %v", sys.ID, err)
		}
	}
	if err := controlEntities.BackfillControlPlaneSecondaryIndexes(ctx, 64); err != nil {
		t.Fatalf("BackfillControlPlaneSecondaryIndexes: %v", err)
	}
	for _, sysID := range []string{drainingSysID, onlineSysID, "sys_acl_ghost"} {
		if err := controlEntities.SyncSystemDrainingIndex(ctx, sysID, domain.SystemDraining, &pastDeadline); err != nil {
			t.Fatalf("SyncSystemDrainingIndex %s: %v", sysID, err)
		}
	}

	svc := newNodeDrainServiceForACLTest(t, clock, execPin, execStore, execEntities)
	if _, err := svc.ReapExpiredLeases(ctx); err != nil {
		t.Fatalf("nodeapi reapDrainingSystemLeases under acl_exec: %v", err)
	}
	due, err := controlEntities.ListDueDrainingSystemIDs(ctx, now, 0, 10)
	if err != nil {
		t.Fatalf("ListDueDrainingSystemIDs: %v", err)
	}
	if len(due) != 1 || due[0] != drainingSysID {
		t.Fatalf("remaining draining index entries = %v, want [%s]", due, drainingSysID)
	}
}

func runACLExecCachePresignCheck(ctx context.Context, t *testing.T, clock *integrationClock, controlEntities, execEntities *redisstore.EntityStore) {
	t.Helper()
	const secretEnvVar = "ACL_EXEC_TEST_CACHE_SECRET"
	t.Setenv(secretEnvVar, `{"access_key_id":"AKIA_ACL_TEST","secret_access_key":"secret-acl-test","region":"us-east-1"}`)
	csID := "cs_acl_exec_1"
	poolID := "pool_acl_cache_1"
	secID := "sec_acl_cache_1"

	if err := controlEntities.Create(ctx, domain.KindSecretRef, mustMarshalEntity(t, domain.SecretRef{
		ID:              secID,
		Provider:        domain.SecretEnv,
		ExternalURI:     secretEnvVar,
		AllowedBindings: []string{"cache"},
	})); err != nil {
		t.Fatalf("create secret ref: %v", err)
	}
	if err := controlEntities.Create(ctx, domain.KindCacheStore, mustMarshalEntity(t, domain.CacheStore{
		ID:              csID,
		Revision:        1,
		Endpoint:        "https://s3.example.test",
		Bucket:          "cache-bucket",
		SecretRef:       secID,
		PresignTTLSec:   300,
		PartSizeBytes:   8 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted/", Untrusted: "untrusted/"},
	})); err != nil {
		t.Fatalf("create cache store: %v", err)
	}
	if err := controlEntities.Create(ctx, domain.KindPool, mustMarshalEntity(t, domain.Pool{
		ID:           poolID,
		CacheStoreID: &csID,
	})); err != nil {
		t.Fatalf("create pool: %v", err)
	}

	resolved, err := cachepresign.ResolveAttemptCacheStore(ctx, execEntities, poolID, nil)
	if err != nil || resolved == nil || resolved.ID != csID {
		t.Fatalf("ResolveAttemptCacheStore = (%+v, %v), want id=%q", resolved, err, csID)
	}

	presigner, closer, err := cachepresign.NewStorageCachePresigner(cachepresign.StorageCachePresignerConfig{
		Entities:         execEntities,
		DefaultRegion:    "us-east-1",
		STSTimeout:       5 * time.Second,
		MaxResponseBytes: 4096,
		Version:          "0.1.0-test",
		Clock:            clock.Now,
	})
	if err != nil {
		t.Fatalf("NewStorageCachePresigner: %v", err)
	}
	if closer != nil {
		defer func() { _ = closer.Close() }()
	}
	minted, err := presigner.PresignCacheBatch(ctx, cachepresign.CachePresignBatchInput{
		AttemptID:  "att_acl_cache_1",
		JobID:      "job_acl_cache_1",
		TenantID:   "tenant-a",
		TrustTier:  "trusted",
		CacheStore: *resolved,
		Items:      []cachepresign.CachePresignItem{{Key: "gocache/v1/action/abcd", Method: http.MethodGet}},
	})
	if err != nil || len(minted) != 1 || minted[0].URL == "" {
		t.Fatalf("PresignCacheBatch (ResolveCacheSecret) = (%+v, %v)", minted, err)
	}
}

func runACLExecDeniedWritesCheck(ctx context.Context, t *testing.T, execClient *redis.ClusterClient) {
	t.Helper()
	mk := keyMaker(t)
	readOnlyKeys := []string{
		mk(redisstore.EntitySlotKey(domain.KindSystem, "sys_acl_deny")),
		mk(redisstore.EntitySlotKey(domain.KindCacheStore, "cs_acl_deny")),
		mk(redisstore.EntitySlotKey(domain.KindPool, "pool_acl_deny")),
		mk(redisstore.EntitySlotKey(domain.KindSecretRef, "sec_acl_deny")),
	}
	for _, key := range readOnlyKeys {
		requireNoPerm(t, "HSET "+key, execClient.HSet(ctx, key, "payload", "{}").Err())
		requireNoPerm(t, "SET "+key, execClient.Set(ctx, key, "x", 0).Err())
		requireNoPerm(t, "DEL "+key, execClient.Del(ctx, key).Err())
	}
	requireNoPerm(t, "ZADD draining index", execClient.ZAdd(ctx, redisstore.SystemDrainingIndexKey(), redis.Z{Score: 1, Member: "sys_x"}).Err())
	requireNoPerm(t, "SET draining backfill marker", execClient.Set(ctx, redisstore.SystemDrainingIndexBackfillCompleteKey(), "1", 0).Err())
}

func TestValkeyClusterACLExecNodePlaneOperationsAndDeniedWrites(t *testing.T) {
	cluster := harness.StartValkeyCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))

	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := &integrationClock{now: now}
	controlPin := redisstore.NewClusterPin(controlClient)
	execPin := redisstore.NewClusterPin(execClient)
	controlEntities, err := redisstore.NewEntityStore(controlPin, clock, a14Pin())
	if err != nil {
		t.Fatalf("control NewEntityStore: %v", err)
	}
	execEntities, err := redisstore.NewEntityStore(execPin, clock, a14Pin())
	if err != nil {
		t.Fatalf("exec NewEntityStore: %v", err)
	}
	execStore := a14Store(t, execClient, clock)

	t.Run("ReapDrainingSystemLeases", func(t *testing.T) {
		runACLExecDrainReapStoreCheck(ctx, t, now, controlClient, controlEntities, execStore)
	})
	t.Run("reapDrainingSystemLeases", func(t *testing.T) {
		runACLExecNodeDrainReaperCheck(ctx, t, clock, controlEntities, execPin, execStore, execEntities)
	})
	t.Run("CachePresignResolveAndSecret", func(t *testing.T) {
		runACLExecCachePresignCheck(ctx, t, clock, controlEntities, execEntities)
	})
	t.Run("DeniedWrites", func(t *testing.T) {
		runACLExecDeniedWritesCheck(ctx, t, execClient)
	})
}
