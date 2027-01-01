//go:build integration

package node

import (
	"bytes"
	"context"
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

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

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
	deadline := harness.TestDeadline(timeout)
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
	for i := range 3 {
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
	case <-time.After(1500 * time.Millisecond): // flake-guard:allow asserts policy self-fence deadline after partition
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
