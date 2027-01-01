//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func seedClusterRuntimeEntities(t *testing.T, cluster *harness.ValkeyCluster) (poolID, systemID, profileID, sourceID, budgetID string) {
	t.Helper()
	client := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Now().UTC()}
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newID := func(kind domain.EntityKind) string {
		id, err := ids.NewEntityID(kind)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	poolID, systemID, profileID, sourceID, budgetID = newID(domain.KindPool), newID(domain.KindSystem), newID(domain.KindExecutionProfile), newID(domain.KindSource), newID(domain.KindBudget)
	adapterID, rateCardID, secretID := newID(domain.KindAdapterType), newID(domain.KindRateCard), newID(domain.KindSecretRef)
	now := clock.Now()
	env := func(id string) domain.Envelope {
		return domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	}
	disk := int64(1 << 30)
	docs := []struct {
		kind domain.EntityKind
		v    any
	}{
		{domain.KindPlatformPolicy, domain.PlatformPolicy{
			Envelope: env(newID(domain.KindPlatformPolicy)), HeartbeatIntervalMs: 100, AcceptTTLMs: 15000,
			RunningLeaseTTLMs: 5000, ReaperIntervalMs: 100, FailoverBudgetMs: 100, SelfFenceMarginMs: 20,
			OfflineLogBufferBytes: 65536, NodeJWTMaxTTLSec: 600, RunnerImageMaxAgeDays: 63,
			Limits: []domain.Limit{{Name: "node_response_body", Value: 65536, Unit: "bytes"}}, ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
			DispatchMode: domain.DispatchLive, DedupePolicy: domain.DedupeNone,
		}},
		{domain.KindAdapterType, domain.AdapterType{Envelope: env(adapterID), Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}}},
		{domain.KindRateCard, domain.RateCard{Envelope: env(rateCardID), Unit: domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now}},
		{domain.KindSecretRef, domain.SecretRef{Envelope: env(secretID), Provider: domain.SecretEnv, ExternalURI: "env://S", RotationVersion: 1, AllowedBindings: []string{"src"}}},
		{domain.KindPool, domain.Pool{Envelope: env(poolID), Name: "m4-cluster", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}},
		{domain.KindExecutionProfile, domain.ExecutionProfile{
			Envelope: env(profileID), PreferredIsolationOrder: []string{string(domain.AdapterNodeDaemon)},
			SpecsByIsolation: map[string]map[string]any{string(domain.AdapterNodeDaemon): {}}, DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20, DiskBytes: &disk},
			TimeoutSec: 60, CachePolicy: "none", AllowedSecretRefs: []string{},
		}},
		{domain.KindSystem, domain.System{
			Envelope: env(systemID), AdapterTypeID: adapterID, PoolID: poolID, Tier: 1,
			Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20, DiskBytes: &disk},
			SupportedIsolation: []string{string(domain.AdapterNodeDaemon)}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities: []string{"linux"}, Labels: []string{"m4"}, TrustPolicy: "trusted", RateCardRef: &rateCardID, MaxConcurrency: 1, Status: domain.SystemOnline,
		}},
		{domain.KindRule, domain.Rule{
			Envelope: env(newID(domain.KindRule)), When: map[string]any{}, Then: map[string]any{}, PoolID: poolID, ApplyProfile: profileID,
			AllowedIsolation: []string{string(domain.AdapterNodeDaemon)}, Weights: map[string]float64{"fit": 1, "load": 1, "pressure": 1, "latency": 1, "health": 1, "cost": 1},
			PsiThresholds: map[string]float64{"cpu_avg10_micro_pct": 0, "memory_avg10_micro_pct": 0, "io_avg10_micro_pct": 0, "max_age_ms": 0}, TierHysteresis: 0, Preemption: false,
		}},
		{domain.KindSource, domain.Source{Envelope: env(sourceID), TrustTier: "trusted", SecretRef: secretID, CronPriorityCap: 100, LabelMapping: map[string]string{}}},
		{domain.KindTenantQuota, domain.TenantQuota{Envelope: env(newID(domain.KindTenantQuota)), TenantID: "m4-cluster", MaxConcurrentJobs: 1, MaxQueuedJobs: 1, MaxBurstSpendUSD24h: 0, MaxAPIRPS: 100, MaxActiveWSStreams: 1}},
		{domain.KindBudget, domain.Budget{Envelope: env(budgetID), Unit: domain.UnitCredits, Window: domain.WindowTotal, Limit: 10}},
	}
	for _, doc := range docs {
		raw, err := json.Marshal(doc.v)
		if err != nil {
			t.Fatal(err)
		}
		if err := entities.Create(context.Background(), doc.kind, raw); err != nil {
			t.Fatalf("seed %s: %v", doc.kind, err)
		}
	}
	if err := entities.SyncBudgetLimit(context.Background(), budgetID, 10, 1); err != nil {
		t.Fatalf("project runtime budget: %v", err)
	}
	sysRaw, _, err := entities.Load(context.Background(), domain.KindSystem, systemID)
	if err != nil {
		t.Fatalf("load runtime system: %v", err)
	}
	var projectedSystem domain.System
	if err := json.Unmarshal(sysRaw, &projectedSystem); err != nil {
		t.Fatalf("decode runtime system: %v", err)
	}
	if err := entities.SyncPoolSystem(context.Background(), projectedSystem, projectedSystem.Revision); err != nil {
		t.Fatalf("project runtime system: %v", err)
	}
	return poolID, systemID, profileID, sourceID, budgetID
}

func clusterAttemptID(t *testing.T, base, operator string) string {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	for {
		status, body, _ := harness.RequestContext(ctx, t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" {
						if id, _ := ev.Data["attempt_id"].(string); id != "" {
							return id
						}
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered missing status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestM4ClusteredWorkflowConcurrencyMigrationAndRunnerBudgetEvidence(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	cluster := sharedA14Cluster.Start(t)
	requireProvisionedACLRoles(t, cluster)
	client := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
	clock := &integrationClock{now: time.Now().UTC()}
	entities, err := redisstore.NewEntityStore(redisstore.NewClusterPin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	migrationCtx := t.Context()
	freshReport, err := entities.MigrateLegacyJobConcurrency(migrationCtx, 100)
	if err != nil {
		t.Fatalf("fresh clustered migration activation: %v", err)
	}
	if freshReport != (redisstore.JobConcurrencyMigrationReport{}) {
		t.Fatalf("fresh clustered migration report=%+v, want no scanned or migrated occupancy", freshReport)
	}
	for _, markerKey := range []string{"{tenant:ctl-job}:conc-id-migration-complete", "{tenant:ctl-job}:conc-id-activated"} {
		value, err := client.Get(migrationCtx, markerKey).Result()
		if err != nil || value != "1" {
			t.Fatalf("fresh clustered migration marker %s=%q err=%v, want exact activation evidence", markerKey, value, err)
		}
	}
	cluster.Reset(t)
	migrationJobID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	repo, group := "GroepOnline/cloudflare", "clustered migration boundary"
	migrationPayload := json.RawMessage(fmt.Sprintf(`{"id":%q,"revision":1,"tenant_id":"t1","state":"queued","impact":{"repository_id":1001,"repo":%q,"source_event":{"concurrency":{"group":%q,"cancel_in_progress":false}}}}`, migrationJobID, repo, group))
	if err := entities.Create(migrationCtx, domain.KindJob, migrationPayload); err != nil {
		t.Fatal(err)
	}
	legacySum := sha256.Sum256([]byte(strings.ToLower(repo) + "\x00" + strings.ToLower(group)))
	legacyKey := "{tenant:ctl-job}:conc:" + fmt.Sprintf("%x", legacySum[:])
	if err := client.HSet(migrationCtx, legacyKey, "holder", migrationJobID).Err(); err != nil {
		t.Fatal(err)
	}
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID, budgetID := seedClusterRuntimeEntities(t, cluster)
	addrs := cluster.Addrs()
	base := harness.StartControlPlanesWithEnv(t, "", jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_REDIS_ADDR":             "",
		"CHEF_REDIS_CLUSTER_ADDRS":    strings.Join(addrs, ","),
		"CHEF_REDIS_CLUSTER_ADDR_MAP": cluster.AddressMap(),
		"CHEF_REDIS_ACL_USER":         "acl_control",
		"CHEF_REDIS_ACL_PASSWORD":     cluster.Password(t, "acl_control"),
		"CHEF_ACCEPT_TTL_MS":          "15000",
		"CHEF_RUNNING_LEASE_TTL_MS":   "5000",
		"CHEF_REAPER_INTERVAL_MS":     "100",
		"CHEF_HEARTBEAT_INTERVAL_MS":  "100",
		"CHEF_FAILOVER_BUDGET_MS":     "100",
		"CHEF_SELF_FENCE_MARGIN_MS":   "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	migrationStatus, migrationBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/meta/capabilities", operator, "", nil)
	if migrationStatus != http.StatusOK {
		t.Fatalf("GET capabilities status=%d body=%s, want 200 after clustered startup migration", migrationStatus, migrationBody)
	}
	for _, markerKey := range []string{"{tenant:ctl-job}:conc-id-migration-complete", "{tenant:ctl-job}:conc-id-activated"} {
		value, err := client.Get(migrationCtx, markerKey).Result()
		if err != nil || value != "1" {
			t.Fatalf("clustered migration marker %s=%q err=%v, want exact activation evidence", markerKey, value, err)
		}
	}
	legacyExists, err := client.Exists(migrationCtx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if legacyExists != 0 {
		t.Fatalf("legacy key %q still exists after clustered startup migration", legacyKey)
	}
	migrationState, err := entities.LoadJobConcurrencyState(migrationCtx, 1001, group)
	if err != nil || migrationState.Holder != migrationJobID || len(migrationState.Pending) != 0 {
		t.Fatalf("clustered migrated exact occupancy=%+v err=%v, want holder %s", migrationState, err, migrationJobID)
	}
	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-cluster","pool_id":%q,"source_id":%q,"profile_id":%q,"budget_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-cluster-job"}`, poolID, sourceID, profileID, budgetID)
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, http.Header{"Idempotency-Key": {"create-m4-cluster-job"}})
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	attemptID := clusterAttemptID(t, base, operator)

	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	tokenFile := writeClusterTokenFile(t, nodeToken)
	ctx, cancel := harness.ContextWithScaledTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "15000", "--running-lease-ttl-ms", "5000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'cluster-budget-ok\\n'; sleep 1",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		debug := a14Client(t, cluster, "acl_control", cluster.Password(t, "acl_control"))
		mk := keyMaker(t)
		sysKey := mk(redisstore.PoolSystemKey(poolID, systemID))
		attKey := mk(redisstore.PoolAttemptKey(poolID, attemptID))
		ctrKey := mk(redisstore.PoolCtrKey(poolID))
		sysHash, _ := debug.HGetAll(t.Context(), sysKey).Result()
		attHash, _ := debug.HGetAll(t.Context(), attKey).Result()
		ctrHash, _ := debug.HGetAll(t.Context(), ctrKey).Result()
		t.Fatalf("chef-runner err=%v output=%s sys=%v att=%v ctr=%v", err, output, sysHash, attHash, ctrHash)
	}

	waitForClusterLog(t, base, operator, attemptID, "cluster-budget-ok")
	mk := keyMaker(t)
	attemptKey := mk(redisstore.PoolAttemptKey(poolID, attemptID))
	attemptHash, err := client.HGetAll(t.Context(), attemptKey).Result()
	if err != nil {
		t.Fatalf("read completed attempt: %v", err)
	}
	if attemptHash["state"] != string(domain.AttemptSucceeded) || attemptHash["renewed_ms"] == "" || attemptHash["measured_usage"] != "1" {
		t.Fatalf("attempt state=%q renewed_ms=%q measured_usage=%q hash=%v", attemptHash["state"], attemptHash["renewed_ms"], attemptHash["measured_usage"], attemptHash)
	}
	if _, present := attemptHash["measured_duration_ms"]; present {
		t.Fatalf("legacy cluster attempt unexpectedly carries measured_duration_ms: %v", attemptHash)
	}
	budgetKey := mk(redisstore.BudgetKey(budgetID))
	reservationsKey := mk(redisstore.BudgetReservationsKey(budgetID))
	settledKey := mk(redisstore.BudgetSettledKey(budgetID))
	waitForAutomaticBudgetSettlement(t, client, budgetKey, reservationsKey, settledKey, attemptID, "1")
	entities, err = redisstore.NewEntityStore(redisstore.NewClusterPin(client), &integrationClock{now: time.Now().UTC()}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	applied, spent, err := entities.SettleBudget(t.Context(), budgetID, attemptID, 1)
	if err != nil || applied || spent != 1 {
		t.Fatalf("settle retry double-charged applied=%v spent=%d err=%v", applied, spent, err)
	}

	// Commit the pool-slot completion directly to model a crash before any
	// inline settlement runs. Only the server maintenance loop can charge it.
	recoveryAttempt := completeWithoutInlineSettlement(t, client, poolID, systemID, budgetID)
	waitForAutomaticBudgetSettlement(t, client, budgetKey, reservationsKey, settledKey, recoveryAttempt, "2")
	actionKey := mk(redisstore.PoolBudgetActionsKey(poolID))
	deadline := harness.TestDeadline(5 * time.Second)
	for {
		_, err := client.ZScore(t.Context(), actionKey, recoveryAttempt).Result()
		if errors.Is(err, redis.Nil) {
			break
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("durable settlement intent was not acknowledged: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	applied, spent, err = entities.SettleBudget(t.Context(), budgetID, recoveryAttempt, 1)
	if err != nil || applied || spent != 2 {
		t.Fatalf("recovered settlement charged twice: applied=%v spent=%d err=%v", applied, spent, err)
	}
}

func completeWithoutInlineSettlement(t *testing.T, client *redis.ClusterClient, poolID, systemID, budgetID string) string {
	t.Helper()
	ctx := t.Context()
	clock := &integrationClock{now: time.Now().UTC()}
	clusterPin := redisstore.NewClusterPin(client)
	store, err := redisstore.NewStore(clusterPin, clock)
	if err != nil {
		t.Fatal(err)
	}
	pin := redisstore.Pin{}
	entities, err := redisstore.NewEntityStore(clusterPin, clock, pin)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := ids.NewEntityID(domain.KindAttempt)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := ids.NewEntityID(domain.KindJob)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := entities.ReserveBudget(ctx, budgetID, attemptID, 1, clock.Now().Add(time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: systemID, AttemptID: attemptID, JobID: jobID, BudgetID: budgetID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: string(domain.AdapterNodeDaemon), EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20}, AcceptTTL: 5 * time.Second,
	}, pin); err != nil {
		t.Fatal(err)
	}
	leaseExp, err := store.LeaseExpiryMs(5 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	fence, _, err := store.ClaimAttemptWithRecoveryAt(ctx, poolID, systemID, attemptID, leaseExp, "", pin)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteAttemptWithLegacyBudgetEvidence(ctx, poolID, systemID, attemptID, fence, redisstore.OutcomeSucceeded, domain.OutcomeClassPassed, "0", "", 1, nil, nil, "", pin); err != nil {
		t.Fatal(err)
	}
	return attemptID
}

type clusterHashReader interface {
	HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd
	HGet(ctx context.Context, key, field string) *redis.StringCmd
}

func waitForAutomaticBudgetSettlement(t *testing.T, client clusterHashReader, budgetKey, reservationsKey, settledKey, attemptID, wantSpent string) {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	for {
		budget, budgetErr := client.HGetAll(t.Context(), budgetKey).Result()
		reservations, reservationErr := client.HGetAll(t.Context(), reservationsKey).Result()
		settled, settledErr := client.HGet(t.Context(), settledKey, attemptID).Result()
		if budgetErr == nil && reservationErr == nil && settledErr == nil &&
			budget["spent"] == wantSpent && budget["reserved"] == "0" && reservations[attemptID] == "" && settled == "1" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("automatic settlement missing budget=%v budget_err=%v reservations=%v reservation_err=%v settled=%q settled_err=%v", budget, budgetErr, reservations, reservationErr, settled, settledErr)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func writeClusterTokenFile(t *testing.T, token string) string {
	t.Helper()
	path := t.TempDir() + "/node-token"
	if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func waitForClusterLog(t *testing.T, base, operator, attemptID, line string) {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	for {
		status, body, _ := harness.RequestContext(ctx, t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID+"/logs", operator, "", nil)
		if status == http.StatusOK && strings.Contains(string(body), line) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("log missing status=%d body=%s line=%q", status, body, line)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
