//go:build integration

package control

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

func pullRequestCancellationJobPayload(t *testing.T, poolID, sourceID, profileID, key string, pullNumber int) string {
	t.Helper()
	now := time.Now().UTC()
	sha := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	impact := &domain.JobImpact{
		WorkloadID: "pull-request-cancellation:test", WorkloadVersion: "1", Repo: "GroepOnline/cloudflare", RepositoryID: 1001,
		HeadSHA: sha, TreeSHA: sha, FreshnessRef: "refs/pull/7/merge", Command: "npm test", LockfileDigest: digest,
		Platform: "linux/amd64", PolicyDigest: digest, ScanFreshnessSec: 300, ScannedAt: now,
		DependencyClosure: []domain.ImpactDependency{{Name: "node", Digest: digest}},
		SourceEvent: &domain.ImpactSourceEvent{
			EventType: "pull_request", Ref: "feature", PullNumber: pullNumber, WorkflowPath: ".github/workflows/ci.yml", WorkflowJobID: "test",
			WorkflowBlobSHA: sha, TriggerEvents: []string{"pull_request"}, ExecutionSemantics: "CANDIDATE_MERGE_EVENT",
			SelectorState: "STATIC", Selectors: []domain.ImpactWorkflowSelector{{Labels: []string{"m4"}}}, TargetUntrustedEphemeral: true,
			Capabilities: &domain.ImpactWorkflowCapabilities{WritePermissions: []string{}, PermissionResolution: "JOB_EXPLICIT", SecretReferences: []string{}},
			FindingCodes: []string{}, ClassificationMode: domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion, ClassificationObservedAt: now,
		},
	}
	admission := map[string]any{
		"tenant_id": "m4-integration", "pool_id": poolID, "source_id": sourceID, "profile_id": profileID,
		"priority": 1, "trust_tier": "trusted", "handoff_mode": domain.HandoffJITEphemeral,
		"estimated_units": 1, "idempotency_key": key, "impact": impact,
	}
	raw, err := json.Marshal(admission)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestControlPullRequestCancellationEndpointEndToEnd(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	poolID, _, profileID, sourceID := seedJobConcurrencyRuntimeEntities(t, valkeyAddr)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	operator := controlToken(t, key, jwks.URL, "control:read control:write")
	reader := controlToken(t, key, jwks.URL, "control:read")

	createJob := func(name string, pullNumber int) (string, int, []byte) {
		t.Helper()
		payload := pullRequestCancellationJobPayload(t, poolID, sourceID, profileID, "job-"+name, pullNumber)
		returnID := ""
		status, body, _ := request(t, http.MethodPost, base+"/v1/control/jobs", operator, payload, http.Header{"Idempotency-Key": {"create-" + name}})
		if status == http.StatusCreated {
			var created struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(body, &created); err != nil {
				t.Fatalf("decode create %s: %v body=%s", name, err, body)
			}
			returnID = created.ID
		}
		return returnID, status, body
	}

	jobID, status, body := createJob("first", 7)
	if status != http.StatusCreated || jobID == "" {
		t.Fatalf("create status=%d id=%q body=%s", status, jobID, body)
	}

	status, body, _ = request(t, http.MethodPost, base+"/v1/control/pull-request-cancellations", reader, `{"repository_id":1001,"pull_number":7}`, http.Header{"Idempotency-Key": {"cancel-pr-7-reader"}})
	if status != http.StatusForbidden {
		t.Fatalf("reader cancellation status=%d body=%s, want 403", status, body)
	}

	status, body, _ = request(t, http.MethodPost, base+"/v1/control/pull-request-cancellations", operator, `{"repository_id":1001,"pull_number":7}`, http.Header{"Idempotency-Key": {"cancel-pr-7"}})
	if status != http.StatusOK {
		t.Fatalf("cancellation status=%d body=%s, want 200", status, body)
	}
	var report struct {
		Scanned         int      `json:"scanned"`
		Matched         int      `json:"matched"`
		Cancelled       int      `json:"cancelled"`
		AlreadyInactive int      `json:"already_inactive"`
		JobIDs          []string `json:"job_ids"`
	}
	if err := json.Unmarshal(body, &report); err != nil {
		t.Fatalf("decode cancellation report: %v body=%s", err, body)
	}
	if report.Scanned < 1 || report.Matched != 1 || report.Cancelled != 1 || report.AlreadyInactive != 0 || len(report.JobIDs) != 1 || report.JobIDs[0] != jobID {
		t.Fatalf("report=%+v jobID=%q", report, jobID)
	}
	replayStatus, replayBody, _ := request(t, http.MethodPost, base+"/v1/control/pull-request-cancellations", operator, `{"repository_id":1001,"pull_number":7}`, http.Header{"Idempotency-Key": {"cancel-pr-7"}})
	if replayStatus != http.StatusOK || string(replayBody) != string(body) {
		t.Fatalf("idempotent replay status=%d body=%s, want exact original %s", replayStatus, replayBody, body)
	}
	status, body, _ = request(t, http.MethodGet, base+"/v1/control/jobs/"+jobID, operator, "", nil)
	if status != http.StatusOK {
		t.Fatalf("get cancelled job status=%d body=%s", status, body)
	}
	var cancelled struct {
		State string `json:"state"`
	}
	if err := json.Unmarshal(body, &cancelled); err != nil || cancelled.State != string(domain.JobCancelled) {
		t.Fatalf("cancelled job state=%q err=%v body=%s", cancelled.State, err, body)
	}

	jobID, status, body = createJob("second-after-release", 7)
	if status != http.StatusCreated || jobID == "" {
		t.Fatalf("post-release admission status=%d id=%q body=%s", status, jobID, body)
	}

	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := entities.AcquirePullRequestAdmissionBarrier(context.Background(), 1001, 7, "integration-holder", 2*time.Second); err != nil {
		t.Fatalf("acquire barrier: %v", err)
	}
	_, status, body = createJob("while-barrier-held", 7)
	if status != http.StatusConflict {
		t.Fatalf("held-barrier admission status=%d body=%s, want 409", status, body)
	}
	released, err := entities.ReleasePullRequestAdmissionBarrier(context.Background(), 1001, 7, "integration-holder")
	if err != nil || !released {
		t.Fatalf("release=%v err=%v", released, err)
	}
	jobID, status, body = createJob("third-after-manual-release", 7)
	if status != http.StatusCreated || jobID == "" {
		t.Fatalf("post-manual-release admission status=%d id=%q body=%s", status, jobID, body)
	}
}
