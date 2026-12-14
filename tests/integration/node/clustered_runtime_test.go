//go:build integration

package node

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	runtimeclient "github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
)

func clusteredClient(t *testing.T, cluster *valkeyCluster, user string) *redis.ClusterClient {
	t.Helper()
	return redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:    cluster.addrs(),
		Dialer:   cluster.dial,
		Username: user,
		Password: cluster.password(t, user),
	})
}

func clusterAddressMap(cluster *valkeyCluster) string {
	parts := make([]string, 0, len(cluster.ports))
	for i, port := range cluster.ports {
		parts = append(parts, net.JoinHostPort(cluster.ip, strconv.Itoa(port))+"="+cluster.published[i])
	}
	return strings.Join(parts, ",")
}

func scopedTokenWithExpiry(t *testing.T, key ed25519.PrivateKey, issuer, subject, scope string, expiresAt time.Time) string {
	t.Helper()
	token, err := jwt.NewBuilder().
		Subject(subject).
		Issuer(issuer).
		Audience([]string{"chefgroep-orchestrator"}).
		IssuedAt(expiresAt.Add(-time.Minute)).
		Expiration(expiresAt).
		Claim("scope", scope).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set("kid", "a25-ed25519"); err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.EdDSA(), key, jws.WithProtectedHeaders(headers)))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

func createClusterJob(t *testing.T, base, operator, poolID, sourceID, profileID, budgetID, key string) string {
	t.Helper()
	payload := fmt.Sprintf(`{"tenant_id":"m4-integration","pool_id":%q,"source_id":%q,"profile_id":%q,"priority":1,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":%q`, poolID, sourceID, profileID, key)
	if budgetID != "" {
		payload += fmt.Sprintf(`,"budget_id":%q`, budgetID)
	}
	payload += "}"
	headers := http.Header{"Idempotency-Key": {"create-" + key}}
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/control/jobs", operator, payload, headers)
	if status != http.StatusCreated {
		t.Fatalf("create job %q status=%d body=%s", key, status, body)
	}
	var job struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &job); err != nil || job.ID == "" {
		t.Fatalf("decode job %q id=%q err=%v body=%s", key, job.ID, err, body)
	}
	return job.ID
}

func offeredAttemptForJob(t *testing.T, base, operator, jobID string) string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type == "attempt.offered" && ev.Data["job_id"] == jobID {
						if id, _ := ev.Data["attempt_id"].(string); id != "" {
							return id
						}
					}
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.offered for job %q missing; last status=%d body=%s", jobID, status, body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func hashFieldOrZero(fields map[string]string, name string) string {
	if value := fields[name]; value != "" {
		return value
	}
	return "0"
}

func waitForClusterJobSnapshot(t *testing.T, base, operator, jobID, wantState string) (map[string]any, string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastBody []byte
	var lastStatus int
	for {
		status, body, headers := harness.Request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, operator, "", nil)
		lastStatus, lastBody = status, body
		if status == http.StatusOK {
			var payload map[string]any
			if err := json.Unmarshal(body, &payload); err == nil && payload["state"] == wantState {
				etag := headers.Get("ETag")
				if etag == "" {
					t.Fatalf("job %q state %q has no ETag", jobID, wantState)
				}
				return payload, etag
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("job %q did not reach state %q; last status=%d body=%s", jobID, wantState, lastStatus, lastBody)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func cancelClusterJob(t *testing.T, base, operator, jobID string) {
	t.Helper()
	for attempts := 0; attempts < 5; attempts++ {
		payload, etag := waitForClusterJobSnapshot(t, base, operator, jobID, "dispatching")
		payload["state"] = "cancelled"
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		status, body, _ := harness.Request(t, http.MethodPut, base+"/v1/control/jobs/"+jobID, operator, string(raw), http.Header{"If-Match": {etag}})
		if status == http.StatusOK {
			return
		}
		if status != http.StatusPreconditionFailed {
			t.Fatalf("cancel job %q status=%d body=%s", jobID, status, body)
		}
	}
	t.Fatalf("cancel job %q remained revision-contended", jobID)
}

func waitForCompletedCancellation(t *testing.T, base, operator, attemptID string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lastStatus int
	var lastBody []byte
	for {
		status, body, _ := harness.Request(t, http.MethodGet, base+"/v1/telemetry/events", operator, "", nil)
		lastStatus, lastBody = status, body
		if status == http.StatusOK {
			var events struct {
				Items []struct {
					Type string         `json:"type"`
					Data map[string]any `json:"data"`
				} `json:"items"`
			}
			if err := json.Unmarshal(body, &events); err == nil {
				for _, ev := range events.Items {
					if ev.Type != "attempt.completed" || ev.Data["attempt_id"] != attemptID {
						continue
					}
					if ev.Data["state"] == "cancelled" && ev.Data["outcome_class"] == "cancelled" && ev.Data["measured_usage"] == float64(0) {
						return
					}
					t.Fatalf("cancellation completion event for %q has wrong evidence: %#v", attemptID, ev.Data)
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("attempt.completed cancellation for %q missing; last status=%d body=%s", attemptID, lastStatus, lastBody)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func countOfferedAttempts(t *testing.T, base, operator, jobID string) int {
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
	count := 0
	for _, ev := range events.Items {
		if ev.Type == "attempt.offered" && ev.Data["job_id"] == jobID {
			count++
		}
	}
	return count
}

// TestM44ClusteredRuntimeEvidence is the integrated M4.4 evidence slice: the
// secretless node/runner workload runs against a real three-node Valkey
// Cluster provisioned with the five canonical ACL roles. It covers atomic
// admission visibility, idempotent job admission, fenced execution, stale
// fencing after lease expiry, and exactly-once budget settlement on retry.
func TestM44ClusteredRuntimeEvidence(t *testing.T) {
	runnerBin := harness.BuildRunner(t)
	cluster := startValkeyCluster(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := cluster.container.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
			t.Errorf("terminate cluster: %v", err)
		}
	})

	admin := redis.NewClient(&redis.Options{Addr: cluster.published[0], Username: cluster.adminUser, Password: cluster.adminPassword})
	aclList, err := admin.Do(t.Context(), "ACL", "LIST").StringSlice()
	_ = admin.Close()
	if err != nil {
		t.Fatalf("acl list: %v", err)
	}
	aclText := strings.Join(aclList, "\n")
	for _, role := range canonicalACLRoles {
		if !strings.Contains(aclText, "user "+role+" ") {
			t.Fatalf("canonical ACL role %q missing from cluster ACLs:\n%s", role, aclText)
		}
	}
	if strings.Contains(aclText, "user default on") {
		t.Fatalf("built-in default user must stay disabled:\n%s", aclText)
	}

	controlClient := clusteredClient(t, cluster, "acl_control")
	defer func() { _ = controlClient.Close() }()
	observer := redis.NewClusterClient(&redis.ClusterOptions{Addrs: cluster.addrs(), Dialer: cluster.dial, Username: cluster.adminUser, Password: cluster.adminPassword})
	defer func() { _ = observer.Close() }()
	poolID, systemID, profileID, sourceID := seedRuntimeEntitiesWithSlots(t, redisstore.NewClusterPin(controlClient))

	jwks, key, _ := harness.StartJWKS(t)
	base := harness.StartControlPlanesWithEnv(t, "", jwks.URL, jwks.URL+"/jwks.json", "", "control,node,telemetry", map[string]string{
		"CHEF_REDIS_CLUSTER_ENABLED":  "true",
		"CHEF_REDIS_CLUSTER_ADDRS":    strings.Join(cluster.addrs(), ","),
		"CHEF_REDIS_CLUSTER_ADDR_MAP": clusterAddressMap(cluster),
		"CHEF_REDIS_ACL_USER":         "acl_control",
		"CHEF_REDIS_ACL_PASSWORD":     cluster.password(t, "acl_control"),
		"CHEF_ACCEPT_TTL_MS":          "5000",
		"CHEF_RUNNING_LEASE_TTL_MS":   "3000",
		"CHEF_REAPER_INTERVAL_MS":     "100",
		"CHEF_HEARTBEAT_INTERVAL_MS":  "100",
		"CHEF_FAILOVER_BUDGET_MS":     "100",
		"CHEF_SELF_FENCE_MARGIN_MS":   "20",
	})
	operator := harness.ControlToken(t, key, jwks.URL, "control:read control:write")

	// Invalid and expired node credentials fail before any lease mutation.
	heartbeatPayload := `{"capacity":{"cpu_millis":100,"memory_bytes":67108864,"disk_bytes":1073741824},"available_slots":1}`
	status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/"+systemID+"/heartbeat", "not-a-jwt", heartbeatPayload, http.Header{"Idempotency-Key": {"bad-jwt"}})
	if status != http.StatusUnauthorized {
		t.Fatalf("invalid JWT heartbeat status=%d body=%s, want 401", status, body)
	}
	expiredToken := scopedTokenWithExpiry(t, key, jwks.URL, systemID, "", time.Now().Add(-time.Minute))
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/node/"+systemID+"/heartbeat", expiredToken, heartbeatPayload, http.Header{"Idempotency-Key": {"expired-jwt"}})
	if status != http.StatusUnauthorized {
		t.Fatalf("expired JWT heartbeat status=%d body=%s, want 401", status, body)
	}

	budgetPayload := `{"unit":"credits","window":"total","limit":10,"reserved":0,"spent":0}`
	status, body, _ = harness.Request(t, http.MethodPost, base+"/v1/control/budgets", operator, budgetPayload, http.Header{"Idempotency-Key": {"m44-budget"}})
	if status != http.StatusCreated {
		t.Fatalf("create budget status=%d body=%s", status, body)
	}
	var budget struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &budget); err != nil || budget.ID == "" {
		t.Fatalf("decode budget id=%q err=%v body=%s", budget.ID, err, body)
	}

	jobID := createClusterJob(t, base, operator, poolID, sourceID, profileID, budget.ID, "m44-job-1")
	attemptID := offeredAttemptForJob(t, base, operator, jobID)
	attemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, attemptID)
	fields, err := observer.HGetAll(t.Context(), attemptKey).Result()
	if err != nil {
		t.Fatalf("read offered attempt projection: %v", err)
	}
	if fields["state"] != "offered" || fields["sys"] != systemID || fields["fence"] == "" || fields["lease_exp"] == "" || fields["capacity_reserved"] != "1" {
		t.Fatalf("offer is not the complete atomic claimable projection: %+v", fields)
	}
	budgetKey := fmt.Sprintf("{bud:%s}", budget.ID)
	budgetFields, err := observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil {
		t.Fatalf("read budget projection: %v", err)
	}
	if budgetFields["reserved"] != "1" || hashFieldOrZero(budgetFields, "spent") != "0" {
		t.Fatalf("dispatch did not reserve exactly one unit before execution: %+v", budgetFields)
	}

	// Replaying the same admission mutation must not create a second attempt or reservation.
	jobIDReplay := createClusterJob(t, base, operator, poolID, sourceID, profileID, budget.ID, "m44-job-1")
	if jobIDReplay != jobID {
		t.Fatalf("idempotent job replay returned id %q, want %q", jobIDReplay, jobID)
	}
	if got := countOfferedAttempts(t, base, operator, jobID); got != 1 {
		t.Fatalf("job replay produced %d attempt.offered events, want exactly 1", got)
	}
	budgetFields, err = observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil || budgetFields["reserved"] != "1" {
		t.Fatalf("job replay changed budget reservation fields=%+v err=%v", budgetFields, err)
	}

	if fields["budget_id"] != budget.ID {
		t.Fatalf("offer budget=%q, want %q", fields["budget_id"], budget.ID)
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
		"--heartbeat-interval-ms", "100", "--accept-ttl-ms", "5000", "--running-lease-ttl-ms", "3000",
		"--reaper-interval-ms", "100", "--failover-budget-ms", "100", "--self-fence-margin-ms", "20", "--output-drain-timeout-ms", "1000", "--offline-log-buffer-bytes", "65536", "--node-max-response-bytes", "65536",
		"/bin/sh", "-c", "printf 'm44-cluster-log\\n'",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("clustered chef-runner err=%v out=%s", err, out)
	}
	if !strings.Contains(string(out), `"attempt_id":"`+attemptID+`"`) || !strings.Contains(string(out), `"ok":true`) {
		t.Fatalf("runner output does not prove clustered attempt %q: %s", attemptID, out)
	}
	waitForAttemptLog(t, base, operator, attemptID, "m44-cluster-log")

	fields, err = observer.HGetAll(t.Context(), attemptKey).Result()
	if err != nil {
		t.Fatalf("read terminal attempt projection: %v", err)
	}
	if fields["state"] != "succeeded" {
		t.Fatalf("terminal attempt state=%q fields=%+v, want succeeded", fields["state"], fields)
	}
	fence, err := strconv.ParseInt(fields["fence"], 10, 64)
	if err != nil || fence < 1 {
		t.Fatalf("terminal fence %q invalid: %v", fields["fence"], err)
	}
	budgetFields, err = observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil {
		t.Fatalf("read settled budget projection: %v", err)
	}
	if hashFieldOrZero(budgetFields, "spent") != "1" || hashFieldOrZero(budgetFields, "reserved") != "0" {
		t.Fatalf("completion did not settle exactly one unit: %+v", budgetFields)
	}
	settledKey := fmt.Sprintf("{bud:%s}:settled", budget.ID)
	settled, err := observer.HGet(t.Context(), settledKey, attemptID).Result()
	if err != nil || settled != "1" {
		t.Fatalf("settled[%s]=%q err=%v, want exactly one unit", attemptID, settled, err)
	}

	// A second completion request for the same terminal outcome must not
	// produce a second budget charge, even when it is not an Idempotency-Key replay.
	client, err := runtimeclient.NewNodeClient(runtimeclient.NodeClientConfig{
		Endpoints: []string{base}, SystemID: systemID, Token: nodeToken, Version: "integration",
		MaxResponseBytes: 65536, RequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.CompleteAttempt(t.Context(), attemptID, fence, runtimeclient.Completion{ExitCode: 0, CompletionID: attemptID + ":retry"}); err != nil {
		t.Fatalf("idempotent terminal completion replay: %v", err)
	}
	budgetFields, err = observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil || hashFieldOrZero(budgetFields, "spent") != "1" || hashFieldOrZero(budgetFields, "reserved") != "0" {
		t.Fatalf("completion retry double-settled budget fields=%+v err=%v", budgetFields, err)
	}

	// A second attempt proves the lease-expiry/fencing boundary in the same
	// clustered topology: expiry is reconciled under a new fence generation and
	// the stale holder cannot mutate it afterwards.
	job2ID := createClusterJob(t, base, operator, poolID, sourceID, profileID, budget.ID, "m44-job-2")
	attempt2ID := offeredAttemptForJob(t, base, operator, job2ID)
	if err := client.Heartbeat(t.Context(), runtimeclient.Heartbeat{
		Capacity:       runtimeclient.Capacity{CPUMillis: 100, MemoryBytes: 67108864, DiskBytes: 1073741824},
		AvailableSlots: 1,
	}); err != nil {
		t.Fatalf("heartbeat before expiry claim: %v", err)
	}
	claimed, err := client.ClaimLease(t.Context(), attempt2ID)
	if err != nil {
		t.Fatalf("claim second clustered attempt: %v", err)
	}
	reservationExpiryKey, err := redisstore.BudgetActiveExpiryKey(budget.ID)
	if err != nil {
		t.Fatal(err)
	}
	expiresBefore, err := observer.ZScore(t.Context(), reservationExpiryKey, attempt2ID).Result()
	if err != nil {
		t.Fatalf("read reservation expiry before rejected renewal: %v", err)
	}
	budgetBeforeRenew, err := observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil {
		t.Fatalf("read budget before rejected renewal: %v", err)
	}
	if _, err := client.RenewLease(t.Context(), attempt2ID, claimed.FenceToken+100); err == nil || !isFenceMismatch(err) {
		t.Fatalf("stale fence renew err=%v, want ERR_FENCE_MISMATCH", err)
	}
	expiresAfter, err := observer.ZScore(t.Context(), reservationExpiryKey, attempt2ID).Result()
	if err != nil || expiresAfter != expiresBefore {
		t.Fatalf("rejected renewal changed reservation expiry: before=%v after=%v err=%v", expiresBefore, expiresAfter, err)
	}
	budgetAfterRenew, err := observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil || budgetAfterRenew["reserved"] != budgetBeforeRenew["reserved"] || budgetAfterRenew["spent"] != budgetBeforeRenew["spent"] {
		t.Fatalf("rejected renewal changed budget accounting: before=%+v after=%+v err=%v", budgetBeforeRenew, budgetAfterRenew, err)
	}
	attempt2Key := fmt.Sprintf("{pool:%s}:att:%s", poolID, attempt2ID)
	deadline := time.Now().Add(10 * time.Second)
	for {
		fields2, err := observer.HGetAll(t.Context(), attempt2Key).Result()
		if err != nil {
			t.Fatalf("read second attempt projection: %v", err)
		}
		if fields2["state"] == "reconciling" {
			if fields2["fence"] == fmt.Sprint(claimed.FenceToken) {
				t.Fatalf("reaper did not advance clustered fence generation: %+v", fields2)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("clustered lease was not reconciled after expiry: %+v", fields2)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := client.CompleteAttempt(t.Context(), attempt2ID, claimed.FenceToken, runtimeclient.Completion{ExitCode: 0, CompletionID: "stale-cluster-holder"}); !isFenceMismatch(err) {
		t.Fatalf("stale clustered holder completion err=%v, want ERR_FENCE_MISMATCH", err)
	}
	reservationKey := fmt.Sprintf("{bud:%s}:resv", budget.ID)
	for {
		exists, err := observer.HExists(t.Context(), reservationKey, attempt2ID).Result()
		if err != nil {
			t.Fatalf("read interrupted reservation: %v", err)
		}
		if !exists {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("interrupted reservation %q was not released", attempt2ID)
		}
		time.Sleep(50 * time.Millisecond)
	}
	budgetFields, err = observer.HGetAll(t.Context(), budgetKey).Result()
	if err != nil {
		t.Fatalf("read post-interruption budget projection: %v", err)
	}
	if hashFieldOrZero(budgetFields, "spent") != "1" || hashFieldOrZero(budgetFields, "reserved") != "0" {
		t.Fatalf("interrupted attempt left an orphan reservation or extra spend: %+v", budgetFields)
	}

	// Cancelling an active canonical Job propagates through the durable pool
	// obligation. While the offer is still unclaimed, exact zero measured usage
	// is safe because no runner accepted the lease or started preparation.
	readReservedCapacity := func() string {
		reserved, err := observer.HGet(t.Context(), fmt.Sprintf("{pool:%s}:ctr", poolID), "reserved:"+systemID).Result()
		if err == redis.Nil {
			return "0"
		}
		if err != nil {
			t.Fatalf("read reserved capacity: %v", err)
		}
		return reserved
	}
	reservedBeforeCancel := readReservedCapacity()
	cancelJobID := createClusterJob(t, base, operator, poolID, sourceID, profileID, budget.ID, "m44-job-cancel")
	cancelAttemptID := offeredAttemptForJob(t, base, operator, cancelJobID)
	cancelClusterJob(t, base, operator, cancelJobID)
	cancelAttemptKey := fmt.Sprintf("{pool:%s}:att:%s", poolID, cancelAttemptID)
	cancelDeadline := time.Now().Add(10 * time.Second)
	for {
		cancelFields, err := observer.HGetAll(t.Context(), cancelAttemptKey).Result()
		if err != nil {
			t.Fatalf("read cancellation attempt projection: %v", err)
		}
		if cancelFields["state"] == "cancelled" {
			if cancelFields["measured_usage"] != "0" || cancelFields["outcome_class"] != "cancelled" || cancelFields["lease_exp"] != "" {
				t.Fatalf("unclaimed cancellation did not produce exact zero-usage evidence: %+v", cancelFields)
			}
			break
		}
		if time.Now().After(cancelDeadline) {
			t.Fatalf("canonical cancellation did not reach the offered pool attempt: %+v", cancelFields)
		}
		time.Sleep(50 * time.Millisecond)
	}
	waitForCompletedCancellation(t, base, operator, cancelAttemptID)
	if reservedCancel := readReservedCapacity(); reservedCancel != reservedBeforeCancel {
		t.Fatalf("cancelled unclaimed offer left reserved capacity %q, want pre-offer baseline %q", reservedCancel, reservedBeforeCancel)
	}
}
