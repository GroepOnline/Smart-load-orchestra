//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi/cachepresign"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

// drainIndexOnlyEntityStore wraps a real acl_exec EntityStore so
// nodeapi.Service.ReapExpiredLeases exercises reapDrainingSystemLeases against
// the live Valkey cluster without triggering unrelated pool/budget full scans.
type drainIndexOnlyEntityStore struct {
	*redisstore.EntityStore
}

func (s *drainIndexOnlyEntityStore) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if kind == domain.KindPool || kind == domain.KindBudget {
		return nil, "", nil
	}
	return s.EntityStore.Scan(ctx, kind, cursor, limit)
}

func mustMarshalJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return raw
}

func requireNoPerm(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s unexpectedly succeeded; want Valkey NOPERM", label)
	}
	if !strings.Contains(strings.ToUpper(err.Error()), "NOPERM") {
		t.Fatalf("%s error = %v; want NOPERM", label, err)
	}
}

func seedExecACLDrainAttempt(ctx context.Context, t *testing.T, controlClient *redis.ClusterClient, controlStore *redisstore.Store, now time.Time, poolID, sysID, attemptID, jobID string) {
	t.Helper()
	key := keyMaker(t)
	sysKey := key(redisstore.PoolSystemKey(poolID, sysID))
	if err := controlClient.HSet(ctx, sysKey,
		"status", string(domain.SystemOnline),
		"max_concurrency", "4",
		"capacity_cpu_millis", "4000",
		"capacity_memory_bytes", "4096",
		"hm:jit_ephemeral", "1",
		"iso:moby-rootless", "1",
		"inflight", "0",
	).Err(); err != nil {
		t.Fatalf("set pool system online: %v", err)
	}
	if _, err := controlStore.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID:         poolID,
		SystemID:       sysID,
		AttemptID:      attemptID,
		JobID:          jobID,
		HandoffMode:    domain.HandoffJITEphemeral,
		Isolation:      "moby-rootless",
		EstimatedUnits: 1,
		Resources:      domain.Resources{CPUMillis: 100, MemoryBytes: 100},
		AcceptTTL:      time.Minute,
	}, a14Pin()); err != nil {
		t.Fatalf("OfferAttempt(%s): %v", attemptID, err)
	}
	if _, _, err := controlStore.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, now.Add(5*time.Minute).UnixMilli(), "claim-"+attemptID, a14Pin()); err != nil {
		t.Fatalf("ClaimAttemptWithRecoveryAt(%s): %v", attemptID, err)
	}
	if err := controlClient.HSet(ctx, sysKey, "status", string(domain.SystemDraining)).Err(); err != nil {
		t.Fatalf("set pool system draining: %v", err)
	}
}

func newExecNodeServiceForDrain(t *testing.T, execPin *redisstore.ClusterPin, execStore *redisstore.Store, execEntities *redisstore.EntityStore, clock *integrationClock) *nodeapi.Service {
	t.Helper()
	deps := nodeapi.Dependencies{
		Entities: &drainIndexOnlyEntityStore{EntityStore: execEntities},
		Store:    execStore,
		Slots:    execPin,
		Clock:    clock,
	}
	if err := deps.PopulateCoreStores(a14Pin(), "node-acl-ws", 16); err != nil {
		t.Fatalf("PopulateCoreStores: %v", err)
	}
	cfg := nodeapi.Config{
		AcceptLeaseTTL:          20 * time.Second,
		RunningLeaseTTL:         45 * time.Second,
		IdempotencyTTL:          time.Minute,
		IdempotencyTenant:       "node-acl-idem",
		TicketTTL:               time.Minute,
		TicketTenant:            "node-acl-ws",
		ChannelPollInterval:     10 * time.Millisecond,
		SettlementRetryInterval: 10 * time.Millisecond,
		SettlementScanPageSize:  10,
		ChannelPageLimit:        10,
		ReaperBatchSize:         10,
		MaxBodyBytes:            1 << 20,
		MaxLogMessages:          8,
		MaxLogMessageBytes:      128,
		MaxStoredLogLines:       64,
		LogRetentionTTL:         time.Minute,
		EventShardCount:         16,
		WritePin:                a14Pin(),
	}
	svc, err := nodeapi.NewService(cfg, deps)
	if err != nil {
		t.Fatalf("nodeapi.NewService: %v", err)
	}
	return svc
}

func verifyExecACLDrainReap(
	ctx context.Context,
	t *testing.T,
	controlClient *redis.ClusterClient,
	controlStore *redisstore.Store,
	controlEntities *redisstore.EntityStore,
	execPin *redisstore.ClusterPin,
	execStore *redisstore.Store,
	execEntities *redisstore.EntityStore,
	clock *integrationClock,
) {
	t.Helper()
	now := clock.Now()
	poolID := domain.DeterministicEntityID(domain.KindPool, "exec-acl-drain-pool")
	dueSysID := domain.DeterministicEntityID(domain.KindSystem, "exec-acl-due-sys")
	staleSysID := domain.DeterministicEntityID(domain.KindSystem, "exec-acl-stale-sys")
	deadline := now.Add(-10 * time.Second)

	dueSys := domain.System{
		ID:              dueSysID,
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		PoolID:          poolID,
		Status:          domain.SystemDraining,
		DrainDeadlineAt: &deadline,
	}
	staleSys := domain.System{
		ID:            staleSysID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		PoolID:        poolID,
		Status:        domain.SystemOnline,
	}
	if err := controlEntities.Create(ctx, domain.KindSystem, mustMarshalJSON(t, dueSys)); err != nil {
		t.Fatalf("create due system: %v", err)
	}
	if err := controlEntities.Create(ctx, domain.KindSystem, mustMarshalJSON(t, staleSys)); err != nil {
		t.Fatalf("create stale system: %v", err)
	}
	if _, err := controlEntities.BackfillSystemDrainingIndex(ctx, 16); err != nil {
		t.Fatalf("BackfillSystemDrainingIndex: %v", err)
	}
	// Inject a stale entry into {tenant:ctl-system}:idx:draining so acl_exec exercises ControlSystemDrainingIndexPrune.
	if err := controlClient.ZAdd(ctx, redisstore.SystemDrainingIndexKey(), redis.Z{
		Score:  float64(deadline.UnixMilli()),
		Member: staleSysID,
	}).Err(); err != nil {
		t.Fatalf("seed stale draining index member: %v", err)
	}

	// 1) Pre-backfill ReapDrainingSystemLeases (legacy ZSCAN fallback + GET completion marker).
	attLegacy := domain.DeterministicEntityID(domain.KindAttempt, "exec-acl-att-legacy")
	jobLegacy := domain.DeterministicEntityID(domain.KindJob, "exec-acl-job-legacy")
	seedExecACLDrainAttempt(ctx, t, controlClient, controlStore, now, poolID, dueSysID, attLegacy, jobLegacy)

	reapedLegacy, err := execStore.ReapDrainingSystemLeases(ctx, poolID, dueSysID, 10, a14Pin())
	if err != nil {
		t.Fatalf("acl_exec pre-backfill ReapDrainingSystemLeases: %v", err)
	}
	if !slices.Equal(reapedLegacy, []string{attLegacy}) {
		t.Fatalf("pre-backfill reaped = %v; want [%s]", reapedLegacy, attLegacy)
	}

	// 2) Post-backfill ReapDrainingSystemLeases (indexed ZRANGE path + GET completion marker).
	if _, err := controlEntities.BackfillPoolSystemLeases(ctx, poolID, 16); err != nil {
		t.Fatalf("BackfillPoolSystemLeases: %v", err)
	}
	attIndexed := domain.DeterministicEntityID(domain.KindAttempt, "exec-acl-att-indexed")
	jobIndexed := domain.DeterministicEntityID(domain.KindJob, "exec-acl-job-indexed")
	seedExecACLDrainAttempt(ctx, t, controlClient, controlStore, now, poolID, dueSysID, attIndexed, jobIndexed)

	reapedIndexed, err := execStore.ReapDrainingSystemLeases(ctx, poolID, dueSysID, 10, a14Pin())
	if err != nil {
		t.Fatalf("acl_exec post-backfill ReapDrainingSystemLeases: %v", err)
	}
	if !slices.Equal(reapedIndexed, []string{attIndexed}) {
		t.Fatalf("post-backfill reaped = %v; want [%s]", reapedIndexed, attIndexed)
	}

	// 3) End-to-end nodeapi reapDrainingSystemLeases via ReapExpiredLeases as acl_exec:
	//    checks readiness marker, lists due draining systems, batch-loads entities,
	//    reaps due draining system, and prunes staleSysID via ControlSystemDrainingIndexPrune.
	svc := newExecNodeServiceForDrain(t, execPin, execStore, execEntities, clock)
	if _, err := svc.ReapExpiredLeases(ctx); err != nil {
		t.Fatalf("acl_exec ReapExpiredLeases (reapDrainingSystemLeases): %v", err)
	}

	members, err := controlClient.ZRange(ctx, redisstore.SystemDrainingIndexKey(), 0, -1).Result()
	if err != nil {
		t.Fatalf("read draining index after prune: %v", err)
	}
	if slices.Contains(members, staleSysID) {
		t.Fatalf("stale system %s was not pruned from draining index: %v", staleSysID, members)
	}
	if !slices.Contains(members, dueSysID) {
		t.Fatalf("due draining system %s was unexpectedly removed from draining index: %v", dueSysID, members)
	}
}

func verifyExecACLCachePresign(
	ctx context.Context,
	t *testing.T,
	controlEntities *redisstore.EntityStore,
	execEntities *redisstore.EntityStore,
	now time.Time,
) {
	t.Helper()
	t.Setenv("TEST_EXEC_ACL_CACHE_SECRET", `{"access_key_id":"AKIAEXECACL","secret_access_key":"SECEXECACL","region":"us-east-1"}`)

	secID := domain.DeterministicEntityID(domain.KindSecretRef, "exec-acl-cache-secret")
	csID := domain.DeterministicEntityID(domain.KindCacheStore, "exec-acl-cache-store")
	poolID := domain.DeterministicEntityID(domain.KindPool, "exec-acl-cache-pool")

	secRef := domain.SecretRef{
		ID:              secID,
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		Provider:        domain.SecretEnv,
		ExternalURI:     "TEST_EXEC_ACL_CACHE_SECRET",
		RotationVersion: 1,
		AllowedBindings: []string{"cache"},
	}
	cs := domain.CacheStore{
		ID:            csID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Endpoint:      "https://s3.example.test",
		Bucket:        "exec-acl-cache",
		SecretRef:     secID,
		PresignTTLSec: 300,
		PartSizeBytes: 5 << 20,
		NamespacePolicy: domain.NamespacePolicy{
			Trusted:   "trusted/",
			Untrusted: "untrusted/",
		},
	}
	pool := domain.Pool{
		ID:            poolID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Name:          "exec-acl-cache-pool",
		CacheStoreID:  &csID,
	}
	if err := controlEntities.Create(ctx, domain.KindSecretRef, mustMarshalJSON(t, secRef)); err != nil {
		t.Fatalf("create secret ref: %v", err)
	}
	if err := controlEntities.Create(ctx, domain.KindCacheStore, mustMarshalJSON(t, cs)); err != nil {
		t.Fatalf("create cache store: %v", err)
	}
	if err := controlEntities.Create(ctx, domain.KindPool, mustMarshalJSON(t, pool)); err != nil {
		t.Fatalf("create pool: %v", err)
	}

	resolved, err := cachepresign.ResolveAttemptCacheStore(ctx, execEntities, poolID, &domain.ExecutionProfile{CachePolicy: "shared"})
	if err != nil {
		t.Fatalf("acl_exec ResolveAttemptCacheStore: %v", err)
	}
	if resolved == nil || resolved.ID != csID {
		t.Fatalf("ResolveAttemptCacheStore = %+v; want %s", resolved, csID)
	}

	authResolver, err := auth.NewResolver(auth.ResolverConfig{MaxSecretBytes: 4096})
	if err != nil {
		t.Fatalf("auth.NewResolver: %v", err)
	}
	t.Cleanup(func() { _ = authResolver.Close() })

	presigner, closer, err := cachepresign.NewStorageCachePresigner(cachepresign.StorageCachePresignerConfig{
		Entities:         execEntities,
		Resolver:         authResolver,
		DefaultRegion:    "us-east-1",
		STSTimeout:       5 * time.Second,
		MaxResponseBytes: 4096,
		Version:          "0.1.0-test",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewStorageCachePresigner: %v", err)
	}
	if closer != nil {
		t.Cleanup(func() { _ = closer.Close() })
	}

	minted, err := presigner.PresignCacheBatch(ctx, cachepresign.CachePresignBatchInput{
		AttemptID:  domain.DeterministicEntityID(domain.KindAttempt, "exec-acl-cache-att"),
		TenantID:   "tenant-acl",
		TrustTier:  "trusted",
		CacheStore: *resolved,
		Items: []cachepresign.CachePresignItem{
			{Key: "gocache/v1/action/abc", Method: http.MethodGet},
		},
	})
	if err != nil {
		t.Fatalf("acl_exec PresignCacheBatch (ResolveCacheSecret): %v", err)
	}
	if len(minted) != 1 || minted[0].URL == "" {
		t.Fatalf("unexpected minted presign batch: %+v", minted)
	}
}

func verifyExecACLDeniedWrites(ctx context.Context, t *testing.T, execClient *redis.ClusterClient) {
	t.Helper()
	key := keyMaker(t)
	readOnlyEntityKeys := []struct {
		name string
		key  string
	}{
		{name: "system", key: key(redisstore.EntitySlotKey(domain.KindSystem, domain.DeterministicEntityID(domain.KindSystem, "denied-sys")))},
		{name: "cache_store", key: key(redisstore.EntitySlotKey(domain.KindCacheStore, domain.DeterministicEntityID(domain.KindCacheStore, "denied-cs")))},
		{name: "pool", key: key(redisstore.EntitySlotKey(domain.KindPool, domain.DeterministicEntityID(domain.KindPool, "denied-pool")))},
		{name: "secret_ref", key: key(redisstore.EntitySlotKey(domain.KindSecretRef, domain.DeterministicEntityID(domain.KindSecretRef, "denied-sec")))},
	}
	for _, tc := range readOnlyEntityKeys {
		requireNoPerm(t, "acl_exec HSET "+tc.name, execClient.HSet(ctx, tc.key, "payload", "{}").Err())
		requireNoPerm(t, "acl_exec DEL "+tc.name, execClient.Del(ctx, tc.key).Err())
		requireNoPerm(t, "acl_exec SET "+tc.name, execClient.Set(ctx, tc.key, "x", 0).Err())
	}

	requireNoPerm(t, "acl_exec SET draining backfill marker", execClient.Set(ctx, redisstore.SystemDrainingIndexBackfillCompleteKey(), "1", 0).Err())
	requireNoPerm(t, "acl_exec ZADD draining index", execClient.ZAdd(ctx, redisstore.SystemDrainingIndexKey(), redis.Z{Score: 1, Member: "sys_x"}).Err())
	requireNoPerm(t, "acl_exec HSET control retention lease", execClient.HSet(ctx, "{tenant:exl}:lease:"+workerlease.KeyControlRetention, "owner", "node").Err())
}

func TestValkeyClusterExecACLDrainReapCachePresignAndWriteBoundaries(t *testing.T) {
	cluster := harness.StartValkeyCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	requireProvisionedACLRoles(t, cluster)

	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := &integrationClock{now: now}

	controlClient := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	execClient := a14Client(t, cluster, "acl_exec", cluster.Password(t, "acl_exec"))

	controlPin := redisstore.NewClusterPin(controlClient)
	execPin := redisstore.NewClusterPin(execClient)

	controlStore := a14Store(t, controlClient, clock)
	execStore := a14Store(t, execClient, clock)

	controlEntities, err := redisstore.NewEntityStore(controlPin, clock, a14Pin())
	if err != nil {
		t.Fatalf("control NewEntityStore: %v", err)
	}
	execEntities, err := redisstore.NewEntityStore(execPin, clock, a14Pin())
	if err != nil {
		t.Fatalf("exec NewEntityStore: %v", err)
	}

	t.Run("drain_reap", func(t *testing.T) {
		verifyExecACLDrainReap(ctx, t, controlClient, controlStore, controlEntities, execPin, execStore, execEntities, clock)
	})
	t.Run("cache_presign", func(t *testing.T) {
		verifyExecACLCachePresign(ctx, t, controlEntities, execEntities, now)
	})
	t.Run("denied_writes", func(t *testing.T) {
		verifyExecACLDeniedWrites(ctx, t, execClient)
	})
}
