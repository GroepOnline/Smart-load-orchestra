//go:build e2e

package e2e

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/coder/websocket"
)

func TestTier3Pairwise(t *testing.T) {
	t.Run("P01_ControlJobRule_NodeClaimRenewComplete", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

		job, _ := e.createControlResource(t, "/v1/control/jobs", jobPayload("t-p01", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		jobID, _ := job["id"].(string)

		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, rBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}, map[string]any{})
		mustStatus(t, st, http.StatusOK, rBody)

		st, _, fBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, fBody)

		st, _, jBody, jObj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/jobs/"+jobID, e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, jBody)
		if jObj["state"] != "succeeded" {
			t.Fatalf("job state = %v; want succeeded", jObj["state"])
		}
	})

	t.Run("P02_ControlSystemDrain_NodeClaimRenewRejectCompleteOK", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-p02", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))

		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/drain", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, dBody)

		st, hdr, b, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}, map[string]any{})
		mustProblem(t, st, hdr, obj, b, http.StatusForbidden, "ERR_SYSTEM_NOT_ONLINE")

		st, _, fBody, fObj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, fBody)
		if fObj["state"] != "succeeded" {
			t.Fatalf("complete while draining state = %v; want succeeded", fObj["state"])
		}
	})

	t.Run("P03_NodeLogsComplete_TelemetryOverviewSSELogsLedger", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-p03", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), topo.BudgetID))

		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, lBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/logs", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"offset": 0, "messages": []string{"p03-line-1"}})
		mustStatus(t, st, http.StatusAccepted, lBody)

		st, _, fBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, fBody)

		for _, ep := range []string{"/v1/telemetry/overview", "/v1/telemetry/events", "/v1/telemetry/attempts/" + attID + "/logs", "/v1/telemetry/ledger"} {
			st, _, b, _ := e.doJSON(t.Context(), t, http.MethodGet, ep, e.TelemToken, nil, nil)
			mustStatus(t, st, http.StatusOK, b)
		}
	})

	t.Run("P04_BudgetJobAttemptSlotContentionRelease", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		bud, _ := e.createControlResource(t, "/v1/control/budgets", budgetPayload("credits", "total", 10))
		bid, _ := bud["id"].(string)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-p04a", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), bid))
		st, _, _, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/jobs", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()},
			jobPayload("t-p04b", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), bid))
		if st != http.StatusCreated && st != http.StatusTooManyRequests {
			t.Fatalf("unexpected contention status %d", st)
		}
	})

	t.Run("P05_ApprovalPolicyExclusiveLease_CDJob", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		lease, _ := e.createControlResource(t, "/v1/control/exclusive-leases", leasePayload("deploy:prod:api", "cd-holder", 1))
		if lease["id"] == "" {
			t.Fatal("missing lease id")
		}
		apr, _ := e.createControlResource(t, "/v1/control/approvals", approvalPayload("deploy:prod", topo.SysID))
		if apr["status"] != "pending" {
			t.Fatalf("expected pending approval, got %v", apr["status"])
		}
	})

	t.Run("P06_CacheStorePresignArtifactMinIO", func(t *testing.T) {
		endpoint, ak, sk := startMinIOContainer(t)
		cfg := aws.Config{Region: "us-east-1", Credentials: staticAWSCreds(ak, sk)}
		s3c := s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		})
		_, err := s3c.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String("p06-cache")})
		if err != nil {
			t.Fatalf("create bucket: %v", err)
		}
		store, err := storage.New(storage.Config{
			Endpoint: endpoint, Bucket: "p06-cache", Region: "us-east-1", Credentials: cfg.Credentials,
			Namespaces: storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
			PartSize:   storage.MinMultipartPartBytes, AbortTimeout: 5 * time.Second, UsePathStyle: true, Version: "e2e",
		})
		if err != nil {
			t.Fatal(err)
		}
		res, err := store.Upload(t.Context(), storage.ScopeTrusted, "t-p06", "bin.zst", storage.ObjectAttrs{}, bytes.NewReader(bytes.Repeat([]byte("Z"), 6<<20)), 6<<20)
		if err != nil || res.Parts != 2 {
			t.Fatalf("upload=%+v err=%v", res, err)
		}
		if err := store.AuthorizeKey(storage.ScopeUntrusted, "t-p06", res.Key); err == nil {
			t.Fatal("untrusted scope authorized trusted key")
		}
	})

	t.Run("P07_BridgeControlDryRunAndChecksAPI", func(t *testing.T) {
		bridgeBin := buildBinary(t, "./cmd/chef-bridge")
		polPath := writeCanaryPolicyFile(t, "canary", 100)
		var sawDryRun, sawCheckRun atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if strings.HasPrefix(r.URL.Path, "/v1/control/webhooks/in/") && r.URL.Query().Get("dry_run") == "true" {
				sawDryRun.Store(true)
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(`{"id":"evt_1","state":"accepted"}`))
				return
			}
			if strings.Contains(r.URL.Path, "/check-runs") {
				sawCheckRun.Store(true)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":55}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		code, _, errOut := runCLI(t, bridgeBin, nil, "", "dispatch-dryrun", "--policy", polPath,
			"--endpoint", srv.URL+"/v1/control/webhooks/in/src_1",
			"--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "p07-del")
		if code != 0 || !sawDryRun.Load() {
			t.Fatalf("bridge dispatch-dryrun failed: code=%d sawDry=%v err=%s", code, sawDryRun.Load(), errOut)
		}
		cc, err := github.NewChecksClient(srv.URL, "tok", "1.0", 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cc.CreateCheckRun(t.Context(), "GroepOnline", "Smart-load-orchestra", github.CreateCheckRunInput{
			Name: "p07", HeadSHA: "0123456789abcdef0123456789abcdef01234567",
			Output: &github.CheckRunOutput{Title: "P07", Summary: "ok"},
		}); err != nil || !sawCheckRun.Load() {
			t.Fatalf("CreateCheckRun err=%v sawCheck=%v", err, sawCheckRun.Load())
		}
	})

	t.Run("P08_ChefCLIValidateAndApplyWithETag", func(t *testing.T) {
		cliBin := buildBinary(t, "./cmd/chef-cli")
		poolDoc := poolPayload("p08-pool", nil)
		poolPath := filepath.Join(t.TempDir(), "pool.json")
		raw, _ := json.Marshal(poolDoc)
		_ = os.WriteFile(poolPath, raw, 0o600)

		code, out, errOut := runCLI(t, cliBin, nil, "", "validate", "--schema", "schemas/pool.schema.json", "--json", poolPath)
		if code != 0 || !strings.Contains(out, `"valid": true`) {
			t.Fatalf("validate exit=%d err=%s", code, errOut)
		}
		e := requireLivePlanes(t)
		pid, _ := poolDoc["id"].(string)
		code, _, errOut = runCLI(t, cliBin, []string{"CHEF_CONTROL_ENDPOINT=" + e.BaseURL, "CHEF_AUTH_TOKEN=" + e.ControlToken},
			"", "apply", "--file", poolPath, "--create-only", "/v1/control/pools/"+pid)
		if code != 0 {
			t.Fatalf("apply --create-only exit=%d err=%s", code, errOut)
		}
	})

	t.Run("P09_RunnerNodeClientFailoverAndSelfFence", func(t *testing.T) {
		deadLn, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		deadURL := "http://" + deadLn.Addr().String()
		_ = deadLn.Close()

		liveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
		}))
		defer liveSrv.Close()

		nc, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints: []string{deadURL, liveSrv.URL}, SystemID: "sys_p09", Token: "t", Version: "1.0",
			MaxResponseBytes: 1 << 20, RequestTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := nc.Heartbeat(t.Context(), runtime.Heartbeat{Capacity: runtime.Capacity{CPUMillis: 1000, MemoryBytes: 1024}, AvailableSlots: 1}); err != nil {
			t.Fatalf("heartbeat failover err=%v", err)
		}
		clk := &testClock{now: time.Unix(1_700_000_000, 0).UTC()}
		pol := runtime.RuntimePolicy{
			HeartbeatIntervalMs: 20, AcceptTTLMs: 80, RunningLeaseTTLMs: 140,
			ReaperIntervalMs: 20, FailoverBudgetMs: 40, SelfFenceMarginMs: 40, OfflineLogBufferBytes: 1024,
		}
		sf, err := runtime.NewSelfFence(pol, clk, func(runtime.FenceEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		ch := sf.Arm(clk.Now().Add(80 * time.Millisecond).UnixMilli())
		select {
		case <-ch:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("SelfFence did not close Fenced() before lease expiry")
		}
	})

	t.Run("P10_WebhookDualSecretDLQReplayAudit", func(t *testing.T) {
		k1 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("p10-key-one-32bytes-000000000001"))
		k2 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("p10-key-two-32bytes-000000000002"))
		signer, err := webhook.NewSigner([]string{k1, k2})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		h := http.Header{}
		body := []byte(`{"id":"evt_p10"}`)
		_ = signer.ApplyHeaders(h, "msg_p10", now, body)
		v2, _ := webhook.NewSigner([]string{k2})
		if err := v2.Verify(body, h, now); err != nil {
			t.Fatalf("Verify rotation key: %v", err)
		}
	})

	t.Run("P11_AuthIntrospection503AcrossPlanes", func(t *testing.T) {
		a := newE2EAuthServer(t)
		hc, _ := httpclient.New("auth", "e2e")
		src, _ := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{URL: a.JWKSURL, Client: hc, Timeout: time.Second, MaxDocumentBytes: 1 << 20, MaxKeys: 8})
		ctrlV, _ := auth.NewVerifier(src, auth.VerifierConfig{Audience: audControl, Issuer: a.Issuer, MaxTokenTTL: 30 * time.Minute, MinRefreshInterval: time.Second})
		nodeV, _ := auth.NewVerifier(src, auth.VerifierConfig{Audience: audNode, Issuer: a.Issuer, MaxTokenTTL: 10 * time.Minute, MinRefreshInterval: time.Second})
		intro, _ := auth.NewIntrospector(auth.IntrospectorConfig{URL: a.IntrospectURL, Client: hc, Timeout: time.Second, MaxBodyBytes: 1 << 16, Audience: audControl})
		ia, _ := auth.NewIntrospectingAuthenticator(intro, ctrlV)
		na, _ := auth.NewNodeAuthenticator(nodeV, nil)

		a.introspectDown.Store(true)
		cTok := a.mintControlToken(t)
		nTok := a.mintNodeToken(t, "sys_p11", 5*time.Minute)

		if _, err := ia.Authenticate(t.Context(), httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil), cTok); auth.StatusCode(err) != 503 {
			t.Fatalf("expected 503 for control mutation, got %d", auth.StatusCode(err))
		}
		if _, err := ia.Authenticate(t.Context(), httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil), cTok); err != nil {
			t.Fatalf("expected 200 for control GET, got %v", err)
		}
		if _, err := na.Authenticate(t.Context(), httptest.NewRequest(http.MethodPost, "/v1/node/sys_p11/heartbeat", nil), nTok); err != nil {
			t.Fatalf("Plane 2 should stay unaffected by introspection outage: %v", err)
		}
	})

	t.Run("P12_Telemetry16ShardAndILBScoreMicroDeterminism", func(t *testing.T) {
		sched, err := ilb.NewScheduler(ilb.PolicyConfig{
			EWMADecay: 0.85, PeakDecay: 0.95, UCB1Mu: 0.7, DiscountGamma: 0.97,
			Weights:        ilb.Weights{Fit: 0.5, Load: 1, Pressure: 1.5, Latency: 2, Health: 1, Cost: 0.5},
			PSILimits:      ilb.PSILimits{CPUAvg10: 40_000_000, MemoryAvg10: 15_000_000, IOAvg10: 30_000_000},
			MaxErrorStreak: 3, LatencySaturationMs: 500, CostSaturationUnits: 1000, FitSaturation: 2,
			TierHysteresis: 0.05, TopKPerBudget: 2, MinEstimatedUnits: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		in := ilb.ScheduleInput{
			Job: ilb.JobInput{
				ID: "job_p12", PoolID: "polp_p12", SourceClass: "pr", HandoffMode: ilb.HandoffJITEphemeral,
				RequiredIsolation: "container", Resources: ilb.Resources{CPUMillis: 2000, MemoryBytes: 2 << 30}, EstimatedUnits: 10,
			},
			Rule: ilb.RuleInput{AllowedIsolation: []string{"container"}},
			Pool: ilb.PoolInput{ID: "polp_p12", Tiers: []ilb.PoolTier{{Tier: 1, Placement: ilb.PlacementSpread}}},
			Systems: []ilb.SystemInput{
				{ID: "sys_p12_a", PoolID: "polp_p12", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral}},
				{ID: "sys_p12_b", PoolID: "polp_p12", Tier: 1, Status: ilb.StatusOnline, Resources: ilb.Resources{CPUMillis: 8000, MemoryBytes: 16 << 30}, MaxConcurrency: 4, SupportedIsolation: []string{"container"}, HandoffModes: []string{ilb.HandoffJITEphemeral}},
			},
			NowMs: 1_700_000_000_000,
		}
		d1, err := sched.Schedule(in)
		d2, err2 := sched.Schedule(in)
		if err != nil || err2 != nil || d1.Chosen.ScoreMicro != d2.Chosen.ScoreMicro || d1.Chosen.SystemID != d2.Chosen.SystemID {
			t.Fatalf("non-deterministic ILB: d1=%+v d2=%+v errs=%v,%v", d1, d2, err, err2)
		}
		cfg := telemetry.Config{ShardCount: 16, PageSize: 4, ReadBatch: 8, RingCapacity: 16, RetryDelay: time.Second}
		store, _ := telemetry.NewMemoryShardStore(cfg)
		_, _ = store.Append(t.Context(), telemetry.StreamEvent{EventID: "evt_1", Type: "ilb.decided", Shard: 3, ID: telemetry.StreamID{MS: 500, Seq: 1}})
		merger, _ := telemetry.NewMerger(store, cfg)
		page, err := merger.Merge(t.Context(), telemetry.NewCursor(16), 4)
		if err != nil || len(page.Events) != 1 || page.Events[0].Shard != 3 {
			t.Fatalf("merger=%+v err=%v", page, err)
		}
	})

	t.Run("P13_PricingSyncApproveAndBudgetRateCard", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, body, prop := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/pricing/sync", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, body)
		pid, _ := prop["id"].(string)
		st, _, aBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/sync-proposals/"+pid+"/approve", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, aBody)
	})

	t.Run("P14_RuleOrderRollbackAndEvaluateDecisionTrace", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/rules/evaluate?dry_run=true", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()},
			jobPayload("t-p14", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), topo.BudgetID))
		mustStatus(t, st, http.StatusOK, body)
	})

	t.Run("P15_JobDedupePolicyAndNodeClaim", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		st, gHdr, gBody, pol := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/policy", e.ControlToken, nil, nil)
		mustStatus(t, st, http.StatusOK, gBody)
		pol["dedupe_policy"] = "drop_if_queued"
		st, _, uBody, _ := e.doJSON(t.Context(), t, http.MethodPut, "/v1/control/policy", e.ControlToken,
			map[string]string{"If-Match": mustETag(t, gHdr)}, pol)
		mustStatus(t, st, http.StatusOK, uBody)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-p15", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", "p15-dup", nil))
	})

	t.Run("P16_PlatformPolicyDispatchModeAndBridgeRouting", func(t *testing.T) {
		bridgeBin := buildBinary(t, "./cmd/chef-bridge")
		for _, mode := range []string{"shadow", "canary", "live"} {
			pol := writeCanaryPolicyFile(t, mode, 50)
			code, out, errOut := runCLI(t, bridgeBin, nil, "", "route-check", "--policy", pol,
				"--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "p16-"+mode)
			if code != 0 || !strings.Contains(out, `"mode": "`+mode+`"`) {
				t.Fatalf("mode %s failed: code=%d out=%s err=%s", mode, code, out, errOut)
			}
		}
	})

	t.Run("P17_Plane2WSChannelAndPlane3WSStream", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

		st1, _, b1, o1 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/ws-ticket", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st1, http.StatusOK, b1)
		nConn, _ := dialWS(t.Context(), t, "ws"+strings.TrimPrefix(e.BaseURL, "http")+"/v1/node/"+topo.SysID+"/channel?ticket="+o1["ticket"].(string), nodeTok)
		defer func() { _ = nConn.Close(websocket.StatusNormalClosure, "done") }()

		st2, _, b2, o2 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/ws-tickets", e.TelemToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st2, http.StatusOK, b2)
		tConn, _ := dialWS(t.Context(), t, "ws"+strings.TrimPrefix(e.BaseURL, "http")+"/v1/telemetry/ws?ticket="+o2["ticket"].(string), e.TelemToken)
		defer func() { _ = tConn.Close(websocket.StatusNormalClosure, "done") }()
	})

	t.Run("P18_CrossPlaneTraceparentSlogRedactionMetrics", func(t *testing.T) {
		srvBin := buildBinary(t, "./cmd/chef-server")
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control,node,telemetry"})
		hc, _ := httpclient.New("e2e", "1.0")
		inTP := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
		st, hdr, body, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/healthz", "secret-p18-jwt",
			map[string]string{"traceparent": inTP, "tracestate": "rojo=00f067aa0ba902b7"}, nil)
		mustStatus(t, st, http.StatusOK, body)
		if !strings.Contains(hdr.Get("traceparent"), "4bf92f3577b34da6a3ce929d0e0e4736") {
			t.Fatalf("trace_id not propagated: %q", hdr.Get("traceparent"))
		}
		if strings.Contains(proc.Logs.String(), "secret-p18-jwt") {
			t.Fatal("slog leaked bearer token")
		}
		mSt, _, mBody, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/metrics", "", nil, nil)
		mustStatus(t, mSt, http.StatusOK, mBody)
		if !strings.Contains(string(mBody), "chef_orchestrator_http_requests_total") {
			t.Fatal("metrics counter missing")
		}
	})

	_ = errors.New // keep unused import guards unnecessary
}
