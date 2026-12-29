//go:build integration

package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	runtimeclient "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/coder/websocket"
)

const integrationOfflineLogBufferBytes = 65536

type runtimeClock struct{}

func (runtimeClock) Now() time.Time { return time.Now().UTC() }

func seedRuntimeEntities(t *testing.T, valkeyAddr string) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithTiming(t, valkeyAddr, 5000, 1000)
}

func seedRuntimeEntitiesWithTiming(t *testing.T, valkeyAddr string, acceptMS, runningMS int64) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithTimingAndNode(t, valkeyAddr, acceptMS, runningMS, "22.23.2")
}

func seedRuntimeEntitiesWithTimingAndNode(t *testing.T, valkeyAddr string, acceptMS, runningMS int64, nodeVersion string) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithTimingAndNodeMode(t, valkeyAddr, acceptMS, runningMS, nodeVersion, domain.DispatchLive)
}

func seedRuntimeEntitiesWithTimingAndNodeMode(t *testing.T, valkeyAddr string, acceptMS, runningMS int64, nodeVersion string, dispatchMode domain.DispatchMode) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	return seedRuntimeEntitiesWithSlotsAndTimingAndNodeMode(t, redisstore.NewStandalonePin(client), acceptMS, runningMS, nodeVersion, dispatchMode)
}

func seedRuntimeEntitiesWithSlots(t *testing.T, slots redisstore.SlotClientProvider) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithSlotsAndTiming(t, slots, 5000, 1000)
}

func seedRuntimeEntitiesWithSlotsAndTiming(t *testing.T, slots redisstore.SlotClientProvider, acceptMS, runningMS int64) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithSlotsAndTimingAndNode(t, slots, acceptMS, runningMS, "22.23.2")
}

func seedRuntimeEntitiesWithSlotsAndTimingAndNode(t *testing.T, slots redisstore.SlotClientProvider, acceptMS, runningMS int64, nodeVersion string) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	return seedRuntimeEntitiesWithSlotsAndTimingAndNodeMode(t, slots, acceptMS, runningMS, nodeVersion, domain.DispatchLive)
}

func seedRuntimeEntitiesWithSlotsAndTimingAndNodeMode(t *testing.T, slots redisstore.SlotClientProvider, acceptMS, runningMS int64, nodeVersion string, dispatchMode domain.DispatchMode) (poolID, systemID, profileID, sourceID string) {
	t.Helper()
	clock := runtimeClock{}
	entities, err := redisstore.NewEntityStore(slots, clock, redisstore.Pin{})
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
	poolID, systemID, profileID, sourceID = newID(domain.KindPool), newID(domain.KindSystem), newID(domain.KindExecutionProfile), newID(domain.KindSource)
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
			Envelope: env(newID(domain.KindPlatformPolicy)), HeartbeatIntervalMs: 100, AcceptTTLMs: acceptMS,
			RunningLeaseTTLMs: runningMS, ReaperIntervalMs: 100, FailoverBudgetMs: 100, SelfFenceMarginMs: 20,
			OfflineLogBufferBytes: integrationOfflineLogBufferBytes, NodeJWTMaxTTLSec: 600, RunnerImageMaxAgeDays: 63,
			Limits: []domain.Limit{{Name: "node_response_body", Value: 65536, Unit: "bytes"}}, ControlEndpoints: []string{"https://exec-control.chefgroep.online"},
			DispatchMode: dispatchMode, DedupePolicy: domain.DedupeNone,
		}},
		{domain.KindAdapterType, domain.AdapterType{Envelope: env(adapterID), Name: domain.AdapterNodeDaemon, ConfigSchema: map[string]any{}}},
		{domain.KindRateCard, domain.RateCard{Envelope: env(rateCardID), Unit: domain.UnitCredits, UnitMultiplier: 1.5, FreeAllowance: 10, Source: domain.RateCardManual, EffectiveAt: now}},
		{domain.KindSecretRef, domain.SecretRef{Envelope: env(secretID), Provider: domain.SecretEnv, ExternalURI: "CHEF_TEST_GH_APP_SECRET", RotationVersion: 1, AllowedBindings: []string{"src", "attempt_git"}}},
		{domain.KindPool, domain.Pool{Envelope: env(poolID), Name: "m4-integration", Tiers: []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}}}},
		{domain.KindExecutionProfile, domain.ExecutionProfile{
			Envelope: env(profileID), PreferredIsolationOrder: []string{"moby-rootless"},
			SpecsByIsolation: map[string]map[string]any{"moby-rootless": {}}, DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 64 << 20, DiskBytes: &disk},
			TimeoutSec: 60, CachePolicy: "none", AllowedSecretRefs: []string{secretID},
		}},
		{domain.KindSystem, domain.System{
			Envelope: env(systemID), AdapterTypeID: adapterID, PoolID: poolID, Tier: 1,
			Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20, DiskBytes: &disk},
			SupportedIsolation: []string{"moby-rootless"}, HandoffModes: []domain.HandoffMode{domain.HandoffJITEphemeral},
			Capabilities: []string{"linux"}, Labels: []string{"m4"}, TrustPolicy: "trusted", RateCardRef: &rateCardID, MaxConcurrency: 4, Status: domain.SystemOnline,
			ToolchainCapabilities: []domain.ToolchainCapability{
				{Toolchain: domain.ToolchainNode, Version: nodeVersion, ProbeOutput: "v" + nodeVersion, ProbedAt: now},
				{Toolchain: domain.ToolchainGo, Version: "1.23.0", ProbeOutput: "go version go1.23.0 linux/amd64", ProbedAt: now},
				{Toolchain: domain.ToolchainUV, Version: "0.13.15", ProbeOutput: "uv 0.13.15 (x86_64-unknown-linux-gnu)", ProbedAt: now},
				{Toolchain: domain.ToolchainRust, Version: "1.98.0", ProbeOutput: "rustc 1.98.0 (012345678 2026-01-01)", ProbedAt: now, ComponentProbes: []domain.ToolchainComponentProbe{
					{Component: domain.ToolchainComponentClippy, ProbeOutput: "clippy 0.1.98 (0123456789 2026-01-01)"},
					{Component: domain.ToolchainComponentRustfmt, ProbeOutput: "rustfmt 1.8.0-stable (0123456789 2026-01-01)"},
				}},
			},
		}},
		{domain.KindRule, domain.Rule{
			Envelope: env(newID(domain.KindRule)), When: map[string]any{}, Then: map[string]any{}, PoolID: poolID, ApplyProfile: profileID,
			AllowedIsolation: []string{"moby-rootless"}, Weights: map[string]float64{"fit": 1, "load": 1, "pressure": 1, "latency": 1, "health": 1, "cost": 1},
			PsiThresholds: map[string]float64{"cpu_avg10_micro_pct": 0, "memory_avg10_micro_pct": 0, "io_avg10_micro_pct": 0, "max_age_ms": 0}, TierHysteresis: 0, Preemption: false,
		}},
		{domain.KindSource, domain.Source{Envelope: env(sourceID), TrustTier: "trusted", SecretRef: secretID, CronPriorityCap: 100, LabelMapping: map[string]string{}}},
		{domain.KindTenantQuota, domain.TenantQuota{Envelope: env(newID(domain.KindTenantQuota)), TenantID: "m4-integration", MaxConcurrentJobs: 4, MaxQueuedJobs: 4, MaxBurstSpendUSD24h: 0, MaxAPIRPS: 100, MaxActiveWSStreams: 4}},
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
	return poolID, systemID, profileID, sourceID
}

func seedAdditionalSystem(t *testing.T, valkeyAddr, poolID, templateSystemID string) string {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), runtimeClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	raw, _, err := entities.Load(context.Background(), domain.KindSystem, templateSystemID)
	if err != nil {
		t.Fatalf("load template system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(runtimeClock{}, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ids.NewEntityID(domain.KindSystem)
	if err != nil {
		t.Fatal(err)
	}
	sys.ID = id
	raw, err = json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
		t.Fatalf("seed additional system: %v", err)
	}
	if err := entities.SyncPoolSystem(context.Background(), sys, sys.Revision); err != nil {
		t.Fatalf("project additional system: %v", err)
	}
	return id
}

func seedRuntimeBudget(t *testing.T, valkeyAddr string) string {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	clock := runtimeClock{}
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id, err := ids.NewEntityID(domain.KindBudget)
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now()
	raw, err := json.Marshal(domain.Budget{
		Envelope: domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Unit:     domain.UnitCredits,
		Window:   domain.WindowTotal,
		Limit:    10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := entities.Create(context.Background(), domain.KindBudget, raw); err != nil {
		t.Fatalf("seed budget: %v", err)
	}
	if err := entities.SyncBudgetLimit(context.Background(), id, 10, 1); err != nil {
		t.Fatalf("project budget limit: %v", err)
	}
	return id
}

// TestM4RuntimeProcessEvidence is the first real-Valkey live-dispatch slice:
// control admission creates an offered attempt, a real chef-runner discovers it
// through the authenticated node channel, claims/renews/logs/completes it, and
// telemetry reads back the attempt log. Failover and restart chaos are separate
// M7 evidence and are not claimed here.
func TestM4RuntimeProcessEvidence(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	budgetID := seedRuntimeBudget(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-job-1","budget_id":%q}`, poolID, sourceID, profileID, budgetID)
	headers := http.Header{"Idempotency-Key": {"create-m4-job"}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, headers)
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("job decode err=%v body=%s", err, body)
	}

	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, body)
	}
	var events struct {
		Items []struct {
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &events); err != nil {
		t.Fatal(err)
	}
	attemptID := ""
	for _, ev := range events.Items {
		if ev.Type == "attempt.offered" {
			attemptID, _ = ev.Data["attempt_id"].(string)
		}
	}
	if attemptID == "" {
		t.Fatalf("attempt.offered missing in events: %s", body)
	}

	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", "http://127.0.0.1:1,"+base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "4000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "sleep 4.2; printf 'm4-integration-log\\n'",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("chef-runner err=%v out=%s", err, out)
	}
	if !strings.Contains(string(out), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(string(out), `"ok":true`) {
		t.Fatalf("runner output does not prove discovered attempt %q: %s", attemptID, out)
	}

	attemptDeadline := harness.TestDeadline(5 * time.Second)
	for {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID, operator, "", nil)
		var attempt struct {
			State              string `json:"state"`
			MeasuredUsage      *int64 `json:"measured_usage"`
			MeasuredDurationMS *int64 `json:"measured_duration_ms"`
		}
		if status == http.StatusOK && json.Unmarshal(body, &attempt) == nil && attempt.State == string(domain.AttemptSucceeded) && attempt.MeasuredUsage != nil && *attempt.MeasuredUsage == 1 && attempt.MeasuredDurationMS == nil {
			break
		}
		if time.Now().After(attemptDeadline) {
			t.Fatalf("attempt status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}

	deadline := harness.TestDeadline(5 * time.Second)
	for {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID+"/logs", operator, "", nil)
		if status == http.StatusOK && strings.Contains(string(body), "m4-integration-log") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("logs status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}

	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/audit", operator, "", nil)
	if status != http.StatusOK || !strings.Contains(string(body), `"resource_id":"`+attemptID+`"`) || !strings.Contains(string(body), `"action":"attempt.offered"`) {
		t.Fatalf("audit status=%d body=%s", status, body)
	}
	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/overview", operator, "", nil)
	var overview struct {
		SnapshotCursor string `json:"snapshot_cursor"`
		Systems        int    `json:"systems"`
	}
	if status != http.StatusOK || json.Unmarshal(body, &overview) != nil || overview.Systems != 1 || overview.SnapshotCursor == "" {
		t.Fatalf("overview status=%d body=%s", status, body)
	}

	ledgerDeadline := harness.TestDeadline(5 * time.Second)
	for {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/ledger", operator, "", nil)
		var ledger struct {
			Items []struct {
				ItemID   string `json:"item_id"`
				BudgetID string `json:"budget_id"`
				Units    int    `json:"units"`
			} `json:"items"`
		}
		ledgerOK := status == http.StatusOK && json.Unmarshal(body, &ledger) == nil
		if ledgerOK {
			ledgerOK = false
			for _, item := range ledger.Items {
				if item.ItemID == attemptID && item.BudgetID == budgetID && item.Units == 1 {
					ledgerOK = true
					break
				}
			}
		}
		if ledgerOK {
			break
		}
		if time.Now().After(ledgerDeadline) {
			t.Fatalf("ledger status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}

	cli := harness.BuildCLI(t)
	cliEnv := append(os.Environ(), "CHEF_CONTROL_ENDPOINT="+base, "CHEF_AUTH_TOKEN="+operator)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"health"}, `"status":"ok"`},
		{[]string{"ready"}, `"valkey":"ok"`},
		{[]string{"job", createdJob.ID}, `"id":"` + createdJob.ID + `"`},
		{[]string{"system", systemID}, `"id":"` + systemID + `"`},
		{[]string{"attempt", attemptID}, `"state":"succeeded"`},
		{[]string{"logs", attemptID}, "m4-integration-log"},
	} {
		cmd := exec.CommandContext(t.Context(), cli, tc.args...)
		cmd.Env = cliEnv
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), tc.want) {
			t.Fatalf("chef-cli %v err=%v out=%s; want %q", tc.args, err, out, tc.want)
		}
	}

	probeDir := t.TempDir()
	for name, output := range map[string]string{"node": "v22.23.5", "python": "Python 3.12.3"} {
		script := "#!/bin/sh\nprintf '%s\\n' '" + output + "'\n"
		if err := os.WriteFile(filepath.Join(probeDir, name), []byte(script), 0o755); err != nil {
			t.Fatalf("write %s probe: %v", name, err)
		}
	}
	probeEnv := make([]string, 0, len(cliEnv)+1)
	for _, item := range cliEnv {
		if !strings.HasPrefix(item, "PATH=") {
			probeEnv = append(probeEnv, item)
		}
	}
	probeEnv = append(probeEnv, "PATH="+probeDir)
	runToolchainRegistration := func(extraArgs ...string) {
		t.Helper()
		args := append([]string{"register-toolchains", systemID, "--toolchains", "node,python", "--probe-timeout", "2s"}, extraArgs...)
		cmd := exec.CommandContext(t.Context(), cli, args...)
		cmd.Env = probeEnv
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), `"probe_output":"v22.23.5"`) || !strings.Contains(string(out), `"probe_output":"Python 3.12.3"`) {
			t.Fatalf("chef-cli %v err=%v out=%s; want exact node/python toolchain evidence", args, err, out)
		}
	}
	readToolchainCapabilities := func() []domain.ToolchainCapability {
		t.Helper()
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/control/systems/"+systemID, operator, "", nil)
		if status != http.StatusOK {
			t.Fatalf("registered system status=%d body=%s", status, body)
		}
		var registeredSystem struct {
			ToolchainCapabilities []domain.ToolchainCapability `json:"toolchain_capabilities"`
		}
		if err := json.Unmarshal(body, &registeredSystem); err != nil {
			t.Fatalf("registered system decode err=%v body=%s", err, body)
		}
		return registeredSystem.ToolchainCapabilities
	}
	runToolchainRegistration("--dry-run")
	if capabilities := readToolchainCapabilities(); len(capabilities) != 4 || capabilities[0].ProbeOutput != "v22.23.2" || capabilities[1].Toolchain != domain.ToolchainGo || capabilities[1].ProbeOutput != "go version go1.23.0 linux/amd64" || capabilities[2].Toolchain != domain.ToolchainUV || capabilities[2].ProbeOutput != "uv 0.13.15 (x86_64-unknown-linux-gnu)" || capabilities[3].Toolchain != domain.ToolchainRust || len(capabilities[3].ComponentProbes) != 2 {
		t.Fatalf("dry-run changed persisted toolchain capabilities=%+v", capabilities)
	}
	runToolchainRegistration()
	if capabilities := readToolchainCapabilities(); len(capabilities) != 2 || capabilities[0].ProbeOutput != "v22.23.5" || capabilities[1].ProbeOutput != "Python 3.12.3" {
		t.Fatalf("registered toolchain capabilities=%+v", capabilities)
	}
	badCLI := exec.CommandContext(t.Context(), cli, "job", createdJob.ID)
	badCLI.Env = append(os.Environ(), "CHEF_CONTROL_ENDPOINT="+base, "CHEF_AUTH_TOKEN="+"invalid-token")
	if out, err := badCLI.CombinedOutput(); err == nil || !strings.Contains(string(out), "401") && !strings.Contains(string(out), "403") {
		t.Fatalf("chef-cli unauthorized err=%v out=%s; want auth failure", err, out)
	}

	readOnly := harness.ControlToken(t, key, jwks.URL, "control:read")
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/telemetry/ws-tickets", readOnly, "", http.Header{"Idempotency-Key": {"telemetry-read-only-forbidden"}})
	if status != http.StatusForbidden {
		t.Fatalf("read-only ticket mutation status=%d body=%s", status, body)
	}

	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/telemetry/ws-tickets", operator, "", http.Header{"Idempotency-Key": {"telemetry-ws-ticket"}})
	if status != http.StatusOK {
		t.Fatalf("ticket status=%d body=%s", status, body)
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(body, &ticket); err != nil || ticket.Ticket == "" {
		t.Fatalf("ticket decode err=%v body=%s", err, body)
	}
	wsURL := "ws" + strings.TrimPrefix(base, "http") + "/v1/telemetry/ws?cursor="
	wsCtx, wsCancel := harness.ContextWithScaledTimeout(t.Context(), 3*time.Second)
	conn, _, err := websocket.Dial(wsCtx, wsURL, &websocket.DialOptions{Subprotocols: []string{"ticket." + ticket.Ticket}})
	if err != nil {
		wsCancel()
		t.Fatalf("websocket dial: %v", err)
	}
	var raw []byte
	for {
		var err error
		_, raw, err = conn.Read(wsCtx)
		if err != nil || strings.Contains(string(raw), "attempt.offered") {
			break
		}
	}
	_ = conn.Close(websocket.StatusNormalClosure, "test done")
	wsCancel()
	if err := wsCtx.Err(); err != nil && !strings.Contains(string(raw), "attempt.offered") {
		t.Fatalf("websocket event wait err=%v last=%s", err, raw)
	}
	if !strings.Contains(string(raw), "attempt.offered") {
		t.Fatalf("websocket event body=%s", raw)
	}
}

func waitForAttemptLog(t *testing.T, base, operator, attemptID, line string) string {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	var combined string
	for {
		combined = ""
		cursor := ""
		status := 0
		for page := 0; page < 100; page++ {
			url := base + "/v1/telemetry/attempts/" + attemptID + "/logs"
			if cursor != "" {
				url += "?cursor=" + cursor
			}
			var body []byte
			status, body, _ = harness.Request(t, http.MethodGet, url, operator, "", nil)
			if status != http.StatusOK {
				combined = string(body)
				break
			}
			combined += string(body)
			if strings.Contains(combined, line) {
				return combined
			}
			var pageBody struct {
				NextCursor *string `json:"next_cursor"`
			}
			if err := json.Unmarshal(body, &pageBody); err != nil || pageBody.NextCursor == nil || *pageBody.NextCursor == "" {
				break
			}
			cursor = *pageBody.NextCursor
		}
		if time.Now().After(deadline) {
			t.Fatalf("logs status=%d body=%s missing %q", status, combined, line)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func isFenceMismatch(err error) bool {
	var apiErr *runtimeclient.APIError
	return errors.As(err, &apiErr) && apiErr.Problem.Code == "ERR_FENCE_MISMATCH"
}

// TestM4LeaseReaperFenceMismatch is the real-Valkey failover boundary: an
// authenticated node heartbeats, enrolls idempotently, claims a live attempt,
// then disappears. The server-side reaper must move the expired lease to
// reconciling with a new fence generation, after which the stale holder can
// neither renew nor complete it. It must never blindly requeue the attempt.
func TestM4LeaseReaperFenceMismatch(t *testing.T) {
	const requestTimeout = 2 * time.Second
	// Budget for the claim response, both live renewals, and scheduling.
	const runningLeaseTTL = 3*requestTimeout + time.Second
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  fmt.Sprint(runningLeaseTTL.Milliseconds()),
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")

	// Authentication and enrollment evidence: the enrollment mutation is
	// idempotent under the same key and body, while the authenticated heartbeat
	// is accepted for the JWT-bound system.
	enrollBody := `{"capabilities":["linux"],"resources":{"cpu_millis":100,"memory_bytes":67108864,"disk_bytes":1073741824}}`
	headers := http.Header{"Idempotency-Key": {"m4-enroll-1"}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/enroll", nodeToken, enrollBody, headers)
	if status != http.StatusCreated {
		t.Fatalf("enroll status=%d body=%s", status, body)
	}
	var enrollment struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &enrollment); err != nil || enrollment.ID == "" {
		t.Fatalf("decode enrollment id=%q err=%v body=%s", enrollment.ID, err, body)
	}
	status, replay, _ := harness.Request(t, http.MethodPost, base+"/v1/node/enroll", nodeToken, enrollBody, headers)
	if status != http.StatusCreated || string(replay) != string(body) {
		t.Fatalf("idempotent enrollment replay status=%d body=%s want=%s", status, replay, body)
	}
	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/node/enroll/"+enrollment.ID+"/status", nodeToken, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read enrollment status=%d body=%s", status, body)
	}

	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-reaper-job"}`, poolID, sourceID, profileID)
	headers = http.Header{"Idempotency-Key": {"create-m4-reaper-job"}}
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, headers)
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, body)
	}
	var events struct {
		Items []struct {
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &events); err != nil {
		t.Fatal(err)
	}
	attemptID := ""
	for _, ev := range events.Items {
		if ev.Type == "attempt.offered" {
			attemptID, _ = ev.Data["attempt_id"].(string)
		}
	}
	if attemptID == "" {
		t.Fatalf("attempt.offered missing in events: %s", body)
	}

	client, err := runtimeclient.NewNodeClient(runtimeclient.NodeClientConfig{
		Endpoints: []string{base}, SystemID: systemID, Token: nodeToken, Version: "integration",
		MaxResponseBytes: 65536, RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Heartbeat(t.Context(), runtimeclient.Heartbeat{
		Capacity:       runtimeclient.Capacity{CPUMillis: 100, MemoryBytes: 67108864, DiskBytes: 1073741824},
		AvailableSlots: 1,
	}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	att, err := client.ClaimLease(t.Context(), attemptID)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if att.FenceToken < 1 || att.State != "claimed" {
		t.Fatalf("claim did not return a live fenced lease: %+v", att)
	}
	if _, err := client.RenewLease(t.Context(), attemptID, att.FenceToken+100); err == nil || !isFenceMismatch(err) {
		t.Fatalf("wrong-fence renew err=%v, want ERR_FENCE_MISMATCH", err)
	}
	if att, err = client.RenewLease(t.Context(), attemptID, att.FenceToken); err != nil {
		t.Fatalf("correct-fence renew: %v", err)
	}

	// Let the renewed lease expire while this holder stays silent. First prove
	// the server-side reaper actually changed the pool projection; only then
	// exercise stale renewal and completion across the failover boundary.
	attemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, attemptID)
	redisClient := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = redisClient.Close() }()
	deadline := time.UnixMilli(att.LeaseExpiresAtMs).Add(5 * time.Second)
	for {
		fields, err := redisClient.HGetAll(t.Context(), attemptKey).Result()
		if err != nil {
			t.Fatalf("read reaped attempt projection: %v", err)
		}
		if fields["state"] == "reconciling" {
			if fields["fence"] == fmt.Sprint(att.FenceToken) {
				t.Fatalf("reaper did not advance fence generation: %+v", fields)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt was not reconciled by server reaper: %+v", fields)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := client.RenewLease(t.Context(), attemptID, att.FenceToken); !isFenceMismatch(err) {
		t.Fatalf("stale holder renewal err=%v, want ERR_FENCE_MISMATCH", err)
	}
	if _, err := client.CompleteAttempt(t.Context(), attemptID, att.FenceToken, runtimeclient.Completion{ExitCode: 0, CompletionID: "stale-holder"}); !isFenceMismatch(err) {
		t.Fatalf("stale holder completion err=%v, want ERR_FENCE_MISMATCH", err)
	}
}

// TestM4OfflineRecoveryDrainsBufferedLogs proves the partition path that a
// simple endpoint-fallback test cannot: the runner is already leased through
// the proxy, the control plane becomes unreachable mid-command, the workload
// keeps running within its fenced lease, log lines remain bounded offline, and
// the first successful post-recovery flush drains them before completion.
func TestM4OfflineRecoveryDrainsBufferedLogs(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "15000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-offline-job"}`, poolID, sourceID, profileID)
	headers := http.Header{"Idempotency-Key": {"create-m4-offline-job"}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, headers)
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, body)
	}
	var events struct {
		Items []struct {
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &events); err != nil {
		t.Fatal(err)
	}
	attemptID := ""
	for _, ev := range events.Items {
		if ev.Type == "attempt.offered" {
			attemptID, _ = ev.Data["attempt_id"].(string)
		}
	}
	if attemptID == "" {
		t.Fatalf("attempt.offered missing in events: %s", body)
	}

	proxy := harness.StartTCPProxy(t, strings.TrimPrefix(base, "http://"))
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", proxy.URL(), "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "15000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'before-partition\\n'; sleep 0.8; printf 'offline-line\\n'; sleep 0.5; printf 'post-resume\\n'; sleep 0.4",
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	waitForAttemptLog(t, base, operator, attemptID, "before-partition")
	proxy.Pause()
	time.Sleep(1000 * time.Millisecond)
	proxy.Resume()
	if err := <-waited; err != nil {
		t.Fatalf("chef-runner offline recovery err=%v out=%s", err, output.String())
	}
	if !strings.Contains(output.String(), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(output.String(), `"ok":true`) {
		t.Fatalf("runner output does not prove recovered attempt %q: %s", attemptID, output.String())
	}
	logs := waitForAttemptLog(t, base, operator, attemptID, "offline-line")
	if !strings.Contains(logs, "post-resume") {
		t.Fatalf("post-resume line missing after offline drain: %s", logs)
	}
}

// TestM7ValkeyRestartRecovery proves persistence and execution recovery when
// the authoritative Valkey process itself restarts mid-attempt: pre-restart
// logs survive, renewal/log failure does not kill the workload, and post-restart
// drain plus completion use the same attempt and fence.
func TestM7ValkeyRestartRecovery(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkey := harness.StartValkeyInstance(t)
	valkeyAddr := valkey.Endpoint
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "15000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobID := createRuntimeJob(t, base, operator, poolID, sourceID, profileID, "m7-valkey-restart-job", "create-m7-valkey-restart-job")
	attemptID := offeredAttemptIDForJob(t, base, operator, jobID)
	resumed := filepath.Join(t.TempDir(), "resumed")
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "15000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", `printf 'before-restart\n'
 for i in $(seq 1 250); do
   if [ -f "$1" ]; then printf 'after-restart\n'; exit 0; fi
   sleep 0.1
 done
 exit 1`, "workload", resumed,
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	waitForAttemptLog(t, base, operator, attemptID, "before-restart")
	valkey.Restart(t)
	// A listening socket alone does not establish that the node recovered.
	// Keep the workload alive through a real renewal before allowing it to exit.
	waitForRestartRenewal(ctx, t, valkeyAddr, poolID, attemptID, waited)
	if err := os.WriteFile(resumed, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := <-waited; err != nil {
		t.Fatalf("chef-runner valkey restart recovery err=%v out=%s", err, output.String())
	}
	if !strings.Contains(output.String(), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(output.String(), `"ok":true`) {
		t.Fatalf("runner output does not prove restart-recovered attempt %q: %s", attemptID, output.String())
	}
	logs := waitForAttemptLog(t, base, operator, attemptID, "before-restart")
	if !strings.Contains(logs, "after-restart") {
		t.Fatalf("post-restart line missing after recovery drain: %s", logs)
	}
}

func waitForRestartRenewal(ctx context.Context, t *testing.T, addr, poolID, attemptID string, waited <-chan error) {
	t.Helper()
	restarted := time.Now().UnixMilli()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = client.Close() }()
	key, err := redisstore.PoolAttemptKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatalf("no post-restart renewal for %s: %v", attemptID, ctx.Err())
		case err := <-waited:
			t.Fatalf("runner exited before post-restart renewal for %s: %v", attemptID, err)
		case <-ticker.C:
			renewed, err := client.HGet(ctx, key, "renewed_ms").Int64()
			if err == nil && renewed > restarted {
				return
			}
		}
	}
}

func createRuntimeJob(t *testing.T, base, operator, poolID, sourceID, profileID, logicalKey, httpKey string) string {
	t.Helper()
	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":%q}`, poolID, sourceID, profileID, logicalKey)
	headers := http.Header{"Idempotency-Key": {httpKey}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, headers)
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var job struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &job); err != nil || job.ID == "" {
		t.Fatalf("decode created job err=%v body=%s", err, body)
	}
	return job.ID
}

func offeredAttemptID(t *testing.T, base, operator string) string {
	t.Helper()
	return offeredAttemptIDForJob(t, base, operator, "")
}

func offeredAttemptIDForJob(t *testing.T, base, operator, jobID string) string {
	t.Helper()
	status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("events status=%d body=%s", status, body)
	}
	var events struct {
		Items []struct {
			Type string         `json:"type"`
			Data map[string]any `json:"data"`
		} `json:"items"`
	}
	if err := json.Unmarshal(body, &events); err != nil {
		t.Fatal(err)
	}
	for _, ev := range events.Items {
		if ev.Type != "attempt.offered" {
			continue
		}
		if jobID != "" {
			if id, _ := ev.Data["job_id"].(string); id != jobID {
				continue
			}
		}
		if id, _ := ev.Data["attempt_id"].(string); id != "" {
			return id
		}
	}
	t.Fatalf("attempt.offered for job %q missing in events: %s", jobID, body)
	return ""
}

func waitForFile(t *testing.T, path string, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitRedisAttemptState(t *testing.T, client *redis.Client, key string, states ...string) map[string]string {
	t.Helper()
	want := make(map[string]bool, len(states))
	for _, state := range states {
		want[state] = true
	}
	deadline := harness.TestDeadline(6 * time.Second)
	for {
		fields, err := client.HGetAll(t.Context(), key).Result()
		if err != nil {
			t.Fatalf("read attempt projection: %v", err)
		}
		if want[fields["state"]] {
			return fields
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt state=%q, want one of %v: %+v", fields["state"], states, fields)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestM7DeterministicPlacementTieBreak proves the end-to-end control-plane
// placement contract with two indistinguishable online systems:
//   - dispatch 0 (both idle: in_flight=0, assignments=0) ties at equal score and
//     deterministically chooses the lexicographically first system;
//   - dispatch 1 (first system holds 1 live reservation, second is idle) spreads
//     onto the second system via live telemetry hydration;
//   - dispatch 2 (both at in_flight=1, assignments=1) ties again at equal score
//     and deterministically chooses the lexicographically first system.
func TestM7DeterministicPlacementTieBreak(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	secondSystemID := seedAdditionalSystem(t, valkeyAddr, poolID, systemID)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,telemetry", nil)
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobIDs := make([]string, 3)
	for i := range jobIDs {
		jobIDs[i] = createRuntimeJob(t, base, operator, poolID, sourceID, profileID, fmt.Sprintf("m7-deterministic-job-%d", i), fmt.Sprintf("create-m7-deterministic-job-%d", i))
	}
	status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/ilb/insights", operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("ilb insights status=%d body=%s", status, body)
	}
	type traceItem struct {
		JobID      string  `json:"job_id"`
		ToSystemID *string `json:"to_system_id"`
		Candidates []struct {
			SystemID   string `json:"system_id"`
			ScoreMicro int    `json:"score_micro"`
		} `json:"candidates"`
	}
	var traces struct {
		Items []traceItem `json:"items"`
	}
	if err := json.Unmarshal(body, &traces); err != nil {
		t.Fatal(err)
	}
	if len(traces.Items) != len(jobIDs) {
		t.Fatalf("trace count=%d body=%s", len(traces.Items), body)
	}
	byJob := make(map[string]traceItem, len(traces.Items))
	for _, item := range traces.Items {
		byJob[item.JobID] = item
	}
	first, second := systemID, secondSystemID
	if second < first {
		first, second = second, first
	}
	steps := []struct {
		jobID       string
		wantWinner  string
		wantOther   string
		expectEqual bool
	}{
		{jobID: jobIDs[0], wantWinner: first, wantOther: second, expectEqual: true},
		{jobID: jobIDs[1], wantWinner: second, wantOther: first, expectEqual: false},
		{jobID: jobIDs[2], wantWinner: first, wantOther: second, expectEqual: true},
	}
	for i, step := range steps {
		trace, ok := byJob[step.jobID]
		if !ok {
			t.Fatalf("missing trace for dispatch %d job %q: %s", i, step.jobID, body)
		}
		if trace.ToSystemID == nil || *trace.ToSystemID != step.wantWinner {
			got := "<nil>"
			if trace.ToSystemID != nil {
				got = *trace.ToSystemID
			}
			t.Fatalf("dispatch %d trace target=%q, want %q: %s", i, got, step.wantWinner, body)
		}
		if len(trace.Candidates) != 2 || trace.Candidates[0].SystemID != step.wantWinner || trace.Candidates[1].SystemID != step.wantOther {
			t.Fatalf("dispatch %d candidate order=%+v, want [%q, %q]", i, trace.Candidates, step.wantWinner, step.wantOther)
		}
		if step.expectEqual && trace.Candidates[0].ScoreMicro != trace.Candidates[1].ScoreMicro {
			t.Fatalf("dispatch %d expected equal-score tie-break, got candidates=%+v", i, trace.Candidates)
		}
		if !step.expectEqual && trace.Candidates[0].ScoreMicro <= trace.Candidates[1].ScoreMicro {
			t.Fatalf("dispatch %d expected idle system to outscore loaded system, got candidates=%+v", i, trace.Candidates)
		}
	}
}

// TestM7RunnerCrashReconcilesLease proves the real process-failure boundary:
// a runner that disappears after claiming cannot complete, the server-side
// reaper advances the fence and the attempt is reconciled rather than blindly
// requeued or completed.
func TestM7RunnerCrashReconcilesLease(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "1000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	createRuntimeJob(t, base, operator, poolID, sourceID, profileID, "m7-runner-crash-job", "create-m7-runner-crash-job")
	attemptID := offeredAttemptID(t, base, operator)

	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "1000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "sleep 30",
	)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	redisClient := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = redisClient.Close() }()
	attemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, attemptID)
	claimed := waitRedisAttemptState(t, redisClient, attemptKey, "claimed", "running")
	if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
		t.Fatalf("kill runner process group: %v", err)
	}
	if err := <-waited; err == nil {
		t.Fatalf("killed runner exited successfully: %s", output.String())
	}

	reconciled := waitRedisAttemptState(t, redisClient, attemptKey, "reconciling")
	if reconciled["fence"] == claimed["fence"] {
		t.Fatalf("runner crash did not advance fence: before=%+v after=%+v", claimed, reconciled)
	}
	if reconciled["state"] == "succeeded" || reconciled["state"] == "failed" {
		t.Fatalf("crashed runner reached terminal completion state: %+v", reconciled)
	}
}

// TestM7OfflineLogLossIsBounded proves the overflow side of the offline
// contract: when the buffer is smaller than the partition-time output, the
// runner drops oldest lines instead of growing unbounded, while the newest
// lines still drain after recovery.
func TestM7OfflineLogLossIsBounded(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "15000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	createRuntimeJob(t, base, operator, poolID, sourceID, profileID, "m7-log-loss-job", "create-m7-log-loss-job")
	attemptID := offeredAttemptID(t, base, operator)

	proxy := harness.StartTCPProxy(t, strings.TrimPrefix(base, "http://"))
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", proxy.URL(), "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "15000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "4096", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'before-loss\\n'; while [ ! -e \"$LOSS_GATE\" ]; do sleep 0.02; done; i=0; while [ \"$i\" -lt 60 ]; do printf 'offline-%02d-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\n' \"$i\"; i=$((i+1)); sleep 0.01; done; printf 'after-loss\\n'; sleep 0.2",
	)
	gateFile := filepath.Join(t.TempDir(), "loss-gate")
	cmd.Env = append(os.Environ(), "LOSS_GATE="+gateFile)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()

	deadline := harness.TestDeadline(5 * time.Second)
	for {
		select {
		case err := <-waited:
			t.Fatalf("chef-runner exited before first log err=%v out=%s", err, output.String())
		default:
		}
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID+"/logs", operator, "", nil)
		if status == http.StatusOK && strings.Contains(string(body), "before-loss") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("first bounded-loss log missing status=%d body=%s runner-output=%s", status, body, output.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	proxy.Pause()
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1800 * time.Millisecond)
	proxy.Resume()
	if err := <-waited; err != nil {
		t.Fatalf("chef-runner bounded log-loss err=%v out=%s", err, output.String())
	}
	logs := waitForAttemptLog(t, base, operator, attemptID, "after-loss")
	if !strings.Contains(logs, "offline-59") {
		t.Fatalf("newest offline line missing after bounded drain: %s", logs)
	}
	if strings.Contains(logs, "offline-00-") {
		t.Fatalf("oldest offline line was retained despite 4096-byte buffer: %s", logs)
	}
}

// TestM7RepresentativeWorkloadRepeatsEndToEnd proves the acceptance happy
// path: representative CI-shaped workload executions repeatedly pass through
// control dispatch, runner claim/execution, completion and telemetry logs.
func TestM7RepresentativeWorkloadRepeatsEndToEnd(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS": "5000", "CHEF_RUNNING_LEASE_TTL_MS": "5000", "CHEF_REAPER_INTERVAL_MS": "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100", "CHEF_FAILOVER_BUDGET_MS": "100", "CHEF_SELF_FENCE_MARGIN_MS": "20",
	})
	runnerBin := harness.BuildRunner(t)
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	if err := os.WriteFile(tokenFile, []byte(harness.ScopedToken(t, key, jwks.URL, systemID, "")), 0o600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		line := fmt.Sprintf("m7-repeat-%d", i)
		jobID := createRuntimeJob(t, base, operator, poolID, sourceID, profileID, line, "create-"+line)
		attemptID := offeredAttemptIDForJob(t, base, operator, jobID)
		// The watchdog is a hang guard, not a performance assertion. The runner
		// policy below permits each individual lifecycle request to take up to
		// the five-second running-lease window under a slow durable store, so a
		// ten-second outer bound contradicts the contract being tested.
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, runnerBin,
			"--run-next", "--node-endpoints", base, "--system-id", systemID, "--token-file", tokenFile,
			"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
			"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "5000",
			"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
			"/bin/sh", "-c", "printf '"+line+"\\n'",
		)
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("repeat %d runner err=%v out=%s", i, err, out)
		}
		if got := waitForAttemptLog(t, base, operator, attemptID, line); !strings.Contains(got, line) {
			t.Fatalf("repeat %d log missing %q: %s", i, line, got)
		}
	}
}

// TestM7PartitionSelfFencesWithinPolicyDeadline proves the partition error
// boundary: when the runner loses the node plane, it stops execution inside
// the configured lease/self-fence deadline instead of completing as a zombie.
func TestM7PartitionSelfFencesWithinPolicyDeadline(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS": "5000", "CHEF_RUNNING_LEASE_TTL_MS": "1000", "CHEF_REAPER_INTERVAL_MS": "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100", "CHEF_FAILOVER_BUDGET_MS": "100", "CHEF_SELF_FENCE_MARGIN_MS": "20",
	})
	runnerBin := harness.BuildRunner(t)
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	createRuntimeJob(t, base, operator, poolID, sourceID, profileID, "m7-partition-job", "create-m7-partition-job")
	attemptID := offeredAttemptID(t, base, operator)
	proxy := harness.StartTCPProxy(t, strings.TrimPrefix(base, "http://"))
	tokenFile := filepath.Join(t.TempDir(), "node-token")
	if err := os.WriteFile(tokenFile, []byte(harness.ScopedToken(t, key, jwks.URL, systemID, "")), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := harness.ContextWithScaledTimeout(t.Context(), 8*time.Second)
	defer cancel()
	startMarker := filepath.Join(t.TempDir(), "workload-started")
	cmd := exec.CommandContext(ctx, runnerBin,
		"--run-next", "--node-endpoints", proxy.URL(), "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "1000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf started > \"$0\"; exec sleep 30", startMarker,
	)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	redisClient := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = redisClient.Close() }()
	attemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, attemptID)
	// "claimed" is written before the claim response reaches the runner; even
	// "running" can precede that response because the store mutation is already
	// durable. Wait for the workload itself so the proxy is paused only after
	// the runner has entered its post-claim fencing window.
	_ = waitRedisAttemptState(t, redisClient, attemptKey, "running")
	if !waitForFile(t, startMarker, 3*time.Second) {
		t.Fatalf("workload did not start before partition: %s", output.String())
	}
	partitionedAt := time.Now()
	proxy.Pause()
	select {
	case err := <-waited:
		if err == nil {
			t.Fatalf("partitioned runner exited successfully: %s", output.String())
		}
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 125 {
			t.Fatalf("partitioned runner exit=%v, want self-fence exit code 125: %s", err, output.String())
		}
	case <-time.After(1500 * time.Millisecond):
		cancel()
		waitErr := <-waited
		t.Fatalf("runner did not self-fence within lease+margin budget after partition; waitErr=%v out=%s", waitErr, output.String())
	}
	if elapsed := time.Since(partitionedAt); elapsed > 1500*time.Millisecond {
		t.Fatalf("self-fence elapsed=%s after partition", elapsed)
	}
	fields := waitRedisAttemptState(t, redisClient, attemptKey, "claimed", "running", "reconciling")
	if fields["state"] == "succeeded" || fields["state"] == "failed" {
		t.Fatalf("zombie runner terminally completed after partition: %+v", fields)
	}
}

// TestM7DuplicateRetriesConverge proves exact idempotent replays and duplicate
// completion retries at the node API boundary: replaying the same mutation key
// returns the same outcome without duplicating offsets, while a retried
// completion under a new key cannot mutate a terminal attempt again.
func TestM7DuplicateRetriesConverge(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "5000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "100",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	createRuntimeJob(t, base, operator, poolID, sourceID, profileID, "m7-duplicate-job", "create-m7-duplicate-job")
	attemptID := offeredAttemptID(t, base, operator)

	hbHeaders := http.Header{"Idempotency-Key": {"m7-dup-heartbeat"}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/"+systemID+"/heartbeat", nodeToken, `{"available_slots":1,"capacity":{"cpu_millis":100,"memory_bytes":67108864,"disk_bytes":1073741824}}`, hbHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("heartbeat status=%d body=%s", status, body)
	}

	claimPayload := fmt.Sprintf(`{"attempt_id":%q}`, attemptID)
	claimHeaders := http.Header{"Idempotency-Key": {"m7-dup-claim"}}
	status, claimBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/"+systemID+"/leases/claim", nodeToken, claimPayload, claimHeaders)
	if status != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", status, claimBody)
	}
	status, replayBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/"+systemID+"/leases/claim", nodeToken, claimPayload, claimHeaders)
	if status != http.StatusOK || !bytes.Equal(replayBody, claimBody) {
		t.Fatalf("claim replay status=%d body=%s want=%s", status, replayBody, claimBody)
	}
	var claimed struct {
		FenceToken int64 `json:"fence_token"`
	}
	if err := json.Unmarshal(claimBody, &claimed); err != nil || claimed.FenceToken < 1 {
		t.Fatalf("decode claim body=%s err=%v", claimBody, err)
	}

	logHeaders := http.Header{"Idempotency-Key": {"m7-dup-log"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	logPayload := `{"offset":0,"messages":["duplicate-line"]}`
	status, logBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/logs", nodeToken, logPayload, logHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("log append status=%d body=%s", status, logBody)
	}
	status, logReplay, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/logs", nodeToken, logPayload, logHeaders)
	if status != http.StatusAccepted || !bytes.Equal(logReplay, logBody) {
		t.Fatalf("log replay status=%d body=%s want=%s", status, logReplay, logBody)
	}

	completeHeaders := http.Header{"Idempotency-Key": {"m7-dup-complete"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	completePayload := `{"exit_code":0,"completion_id":"m7-duplicate-completion"}`
	status, completeBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, completePayload, completeHeaders)
	if status != http.StatusOK {
		t.Fatalf("complete status=%d body=%s", status, completeBody)
	}
	status, completeReplay, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, completePayload, completeHeaders)
	if status != http.StatusOK || !bytes.Equal(completeReplay, completeBody) {
		t.Fatalf("complete replay status=%d body=%s want=%s", status, completeReplay, completeBody)
	}

	secondHeaders := http.Header{"Idempotency-Key": {"m7-dup-complete-second"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	status, secondBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, completePayload, secondHeaders)
	if status != http.StatusOK || !bytes.Equal(secondBody, completeBody) {
		t.Fatalf("terminal completion retry status=%d body=%s want=%s", status, secondBody, completeBody)
	}

	redisClient := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = redisClient.Close() }()
	logKey := fmt.Sprintf("{pool:%s}:att:%s:logs", poolID, attemptID)
	fields, err := redisClient.HGetAll(t.Context(), logKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(fields) != 1 || fields["0"] != "duplicate-line" {
		t.Fatalf("duplicate log retry produced fields=%+v", fields)
	}
	attemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, attemptID)
	attempt := waitRedisAttemptState(t, redisClient, attemptKey, "succeeded")
	if attempt["state"] != "succeeded" {
		t.Fatalf("attempt after duplicate retries=%+v", attempt)
	}
}

func cancelRuntimeJob(t *testing.T, base, operator, jobID string) {
	t.Helper()
	for attempts := 0; attempts < 5; attempts++ {
		status, body, headers := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, operator, "", nil)
		if status != http.StatusOK {
			t.Fatalf("load job %q for cancellation status=%d body=%s", jobID, status, body)
		}
		etag := headers.Get("ETag")
		if etag == "" {
			t.Fatalf("job %q cancellation load has no ETag", jobID)
		}
		var payload map[string]any
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatal(err)
		}
		payload["state"] = "cancelled"
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		status, putBody, _ := harness.Request(t, http.MethodPut, base+"/v1/control/jobs/"+jobID, operator, string(raw), http.Header{"If-Match": {etag}})
		if status == http.StatusOK {
			return
		}
		if status != http.StatusPreconditionFailed {
			t.Fatalf("cancel job %q status=%d body=%s", jobID, status, putBody)
		}
	}
	t.Fatalf("cancel job %q remained revision-contended", jobID)
}

func waitForRuntimeAttemptState(t *testing.T, base, operator, attemptID string, want domain.AttemptState) map[string]any {
	t.Helper()
	deadline := harness.TestDeadline(5 * time.Second)
	var lastStatus int
	var lastBody []byte
	for {
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID, operator, "", nil)
		lastStatus, lastBody = status, body
		if status == http.StatusOK {
			var attempt map[string]any
			if err := json.Unmarshal(body, &attempt); err == nil && attempt["state"] == string(want) {
				return attempt
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt %q did not reach %s; last status=%d body=%s", attemptID, want, lastStatus, lastBody)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestM4RunnerCooperativeCancellationEvidence(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	budgetID := seedRuntimeBudget(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "50",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-job-cancel","budget_id":%q}`, poolID, sourceID, profileID, budgetID)
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, http.Header{"Idempotency-Key": {"create-m4-cancel-job"}})
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("job decode err=%v body=%s", err, body)
	}
	attemptID := ""
	deadline := harness.TestDeadline(5 * time.Second)
	for attemptID == "" {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" && ev.Data["job_id"] == createdJob.ID {
						attemptID, _ = ev.Data["attempt_id"].(string)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered missing for cancellation job; last status=%d body=%s", status, body)
		}
		time.Sleep(25 * time.Millisecond)
	}

	tokenFile := filepath.Join(t.TempDir(), "node-token")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	if err := os.WriteFile(tokenFile, []byte(nodeToken), 0o600); err != nil {
		t.Fatal(err)
	}
	runCtx, stopRunner := harness.ContextWithScaledTimeout(t.Context(), 8*time.Second)
	defer stopRunner()
	cmd := exec.CommandContext(runCtx, runnerBin,
		"--run-next", "--node-endpoints", "http://127.0.0.1:1,"+base, "--system-id", systemID, "--token-file", tokenFile,
		"--cpu-millis", "100", "--memory-bytes", "67108864", "--disk-bytes", "1073741824", "--available-slots", "1",
		"--heartbeat-interval-ms", "50", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "4000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'before-cancel\\n'; sleep 30; printf 'after-cancel\\n'",
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptRunning)
	cancelRuntimeJob(t, base, operator, createdJob.ID)

	startedWaiting := time.Now()
	err := <-waitCh
	if elapsed := time.Since(startedWaiting); elapsed > 3*time.Second {
		t.Fatalf("runner cancellation took %s after canonical cancellation", elapsed)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 125 {
		t.Fatalf("runner wait err=%v out=%s, want exit 125", err, output.String())
	}
	if !strings.Contains(output.String(), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(output.String(), `"exit_code":125`) {
		t.Fatalf("runner output does not prove cancelled attempt %q: %s", attemptID, output.String())
	}

	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptCancelled)
	deadline = harness.TestDeadline(5 * time.Second)
	completionSeen := false
	for !completionSeen {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.completed" && ev.Data["attempt_id"] == attemptID {
						if ev.Data["state"] != string(domain.AttemptCancelled) || ev.Data["outcome_class"] != string(domain.OutcomeClassCancelled) || ev.Data["log_complete"] != true {
							t.Fatalf("runner cancellation completion evidence=%v, want cancelled exact complete logs", ev.Data)
						}
						completionSeen = true
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.completed cancellation evidence missing; last status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
	deadline = harness.TestDeadline(5 * time.Second)
	for {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/attempts/"+attemptID+"/logs", operator, "", nil)
		if status == http.StatusOK && strings.Contains(string(body), "before-cancel") {
			if strings.Contains(string(body), "after-cancel") {
				t.Fatalf("cancelled workload continued after process-group kill: %s", body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cancellation logs status=%d body=%s", status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestM4NaturalCompletionAfterCancellationRequestFailsClosed(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	poolID, systemID, profileID, sourceID := seedRuntimeEntities(t, valkeyAddr)
	budgetID := seedRuntimeBudget(t, valkeyAddr)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_ACCEPT_TTL_MS":         "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":  "4000",
		"CHEF_REAPER_INTERVAL_MS":    "100",
		"CHEF_HEARTBEAT_INTERVAL_MS": "50",
		"CHEF_FAILOVER_BUDGET_MS":    "100",
		"CHEF_SELF_FENCE_MARGIN_MS":  "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")
	nodeToken := harness.ScopedToken(t, key, jwks.URL, systemID, "")
	enrollBody := `{"capabilities":["linux"],"resources":{"cpu_millis":100,"memory_bytes":67108864,"disk_bytes":1073741824}}`
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/enroll", nodeToken, enrollBody, http.Header{"Idempotency-Key": {"m4-cancel-race-enroll"}})
	if status != http.StatusCreated {
		t.Fatalf("enroll status=%d body=%s", status, body)
	}
	jobPayload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"m4-job-cancel-race","budget_id":%q}`, poolID, sourceID, profileID, budgetID)
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, jobPayload, http.Header{"Idempotency-Key": {"create-m4-cancel-race-job"}})
	if status != http.StatusCreated {
		t.Fatalf("create job status=%d body=%s", status, body)
	}
	var createdJob struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &createdJob); err != nil || createdJob.ID == "" {
		t.Fatalf("job decode err=%v body=%s", err, body)
	}
	attemptID := ""
	deadline := harness.TestDeadline(5 * time.Second)
	for attemptID == "" {
		status, body, _ = harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" && ev.Data["job_id"] == createdJob.ID {
						attemptID, _ = ev.Data["attempt_id"].(string)
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered missing for cancellation race job; last status=%d body=%s", status, body)
		}
		time.Sleep(25 * time.Millisecond)
	}
	client, err := runtimeclient.NewNodeClient(runtimeclient.NodeClientConfig{
		Endpoints: []string{base}, SystemID: systemID, Token: nodeToken, Version: "integration",
		MaxResponseBytes: 65536, RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Heartbeat(t.Context(), runtimeclient.Heartbeat{
		Capacity:       runtimeclient.Capacity{CPUMillis: 100, MemoryBytes: 67108864, DiskBytes: 1073741824},
		AvailableSlots: 1,
	}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	claimed, err := client.ClaimLease(t.Context(), attemptID)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	cancelRuntimeJob(t, base, operator, createdJob.ID)

	completeHeaders := http.Header{"Idempotency-Key": {"m4-cancel-race-natural"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, `{"exit_code":0,"completion_id":"m4-natural-before-cancel-visibility","outcome_class":"passed"}`, completeHeaders)
	if status != http.StatusConflict {
		t.Fatalf("natural completion after cancellation request status=%d body=%s, want fail-closed conflict", status, body)
	}
	attempt := waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptClaimed)
	if attempt["outcome_class"] != nil || attempt["measured_usage"] != nil {
		t.Fatalf("rejected natural completion fabricated terminal evidence=%v", attempt)
	}

	completeHeaders = http.Header{"Idempotency-Key": {"m4-cancel-race-cancelled"}, "X-Fence-Token": {fmt.Sprint(claimed.FenceToken)}}
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/complete", nodeToken, `{"exit_code":125,"completion_id":"m4-cancelled-after-request","outcome_class":"cancelled","measured_usage":0,"log_complete":true}`, completeHeaders)
	if status != http.StatusOK {
		t.Fatalf("cancelled completion after cancellation request status=%d body=%s", status, body)
	}
	waitForRuntimeAttemptState(t, base, operator, attemptID, domain.AttemptCancelled)
}
