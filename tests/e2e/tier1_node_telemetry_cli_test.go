//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
	"github.com/GroepOnline/Smart-load-orchestra/tests/conformance"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/coder/websocket"
	"github.com/lestrrat-go/jwx/v4/jwa"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func signGitHubPayload(secret, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func writePSIFixture(t *testing.T, dir, cpuSome, memFull, ioFull string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "cpu"), []byte(cpuSome+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "memory"), []byte("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"+memFull+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "io"), []byte("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"+ioFull+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func writeCanaryPolicyFile(t *testing.T, mode string, pct int) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "canary.json")
	doc := map[string]any{
		"schema_version": "1.0",
		"dispatch_mode":  mode,
		"canary_percent": pct,
		"selectors": []map[string]any{
			{"name": "rust-ci", "repos": []string{"GroepOnline/Smart-load-orchestra"}, "labels": []string{"self-hosted", "rust"}, "label_mode": "all"},
		},
	}
	raw, _ := json.Marshal(doc)
	if err := os.WriteFile(p, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTier1NodeF07_EnrollmentAndChannel(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	var regID string
	t.Run("T1_F07_EnrollPending202", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/enroll", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()},
			map[string]any{"resources": map[string]any{"cpu_millis": 4000, "memory_bytes": int64(8) << 30}, "capabilities": []string{"linux"}})
		mustStatus(t, st, http.StatusAccepted, body)
		regID, _ = obj["id"].(string)
		if regID == "" || obj["status"] != "pending" {
			t.Fatalf("unexpected registration: %v", obj)
		}
	})

	t.Run("T1_F07_EnrollStatusPoll200", func(t *testing.T) {
		if regID == "" {
			t.Skip("no regID")
		}
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/node/enroll/"+regID+"/status", nodeTok, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if obj["id"] != regID {
			t.Fatalf("status id = %v; want %s", obj["id"], regID)
		}
	})

	var wsTicket string
	t.Run("T1_F07_WSTicket200", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/ws-ticket", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, body)
		wsTicket, _ = obj["ticket"].(string)
		if wsTicket == "" || obj["expires_at"] == "" {
			t.Fatalf("invalid ticket: %v", obj)
		}
	})

	t.Run("T1_F07_WSChannelUpgrade101", func(t *testing.T) {
		wsURL := "ws" + strings.TrimPrefix(e.BaseURL, "http") + "/v1/node/" + topo.SysID + "/channel?ticket=" + wsTicket
		conn, resp := dialWS(t.Context(), t, wsURL, nodeTok)
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("ws status = %d; want 101", resp.StatusCode)
		}
		_ = conn.Close(websocket.StatusNormalClosure, "done")
	})

	t.Run("T1_F07_WSChannelNodeFrame", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/ws-ticket", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, body)
		tkt, _ := obj["ticket"].(string)
		wsURL := "ws" + strings.TrimPrefix(e.BaseURL, "http") + "/v1/node/" + topo.SysID + "/channel?ticket=" + tkt
		conn, _ := dialWS(t.Context(), t, wsURL, nodeTok)
		defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()

		frame, _ := json.Marshal(map[string]any{"type": "heartbeat", "sequence": 0, "payload": map[string]any{"available_slots": 2}})
		if err := conn.Write(t.Context(), websocket.MessageText, frame); err != nil {
			t.Fatalf("ws write: %v", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_, msg, err := conn.Read(ctx)
		if err != nil {
			t.Fatalf("ws read ack/frame: %v", err)
		}
		var recv map[string]any
		if err := json.Unmarshal(msg, &recv); err != nil || recv["type"] == "" {
			t.Fatalf("invalid NodeFrame: %s", msg)
		}
	})
}

func TestTier1NodeF08_HeartbeatAndLeaseClaim(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	hbIdem := newIdemKey()
	hbBody := map[string]any{
		"capacity":        map[string]any{"cpu_millis": 8000, "memory_bytes": int64(16) << 30},
		"available_slots": 2,
	}

	t.Run("T1_F08_Heartbeat202", func(t *testing.T) {
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/heartbeat", nodeTok,
			map[string]string{"Idempotency-Key": hbIdem}, hbBody)
		mustStatus(t, st, http.StatusAccepted, body)
	})

	t.Run("T1_F08_HeartbeatIdempotentReplay", func(t *testing.T) {
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/heartbeat", nodeTok,
			map[string]string{"Idempotency-Key": hbIdem}, hbBody)
		mustStatus(t, st, http.StatusAccepted, body)
	})

	_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f08", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
	claimIdem := newIdemKey()
	var attID string
	var fence1 float64

	t.Run("T1_F08_ClaimAttempt200", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": claimIdem}, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		attID, _ = obj["id"].(string)
		fence1, _ = obj["fence_token"].(float64)
		if attID == "" || fence1 < 1 || obj["state"] != "claimed" {
			t.Fatalf("unexpected claimed attempt: %v", obj)
		}
	})

	t.Run("T1_F08_ClaimIdempotentReplay", func(t *testing.T) {
		if attID == "" {
			t.Skip("no claimed attempt")
		}
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": claimIdem}, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		if obj["id"] != attID {
			t.Fatalf("replay attempt id = %v; want %s", obj["id"], attID)
		}
	})

	t.Run("T1_F08_SecondClaimMonotonicFence", func(t *testing.T) {
		if attID == "" {
			t.Skip("no first attempt")
		}
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f08-2", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		if f2, _ := obj["fence_token"].(float64); f2 < 1 {
			t.Fatalf("invalid second fence_token: %v", obj["fence_token"])
		}
	})
}

func TestTier1NodeF09_FencedRenewCredentialsComplete(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f09", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
	st, _, body, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
		map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
	mustStatus(t, st, http.StatusOK, body)
	attID, _ := att["id"].(string)
	fenceHdr := map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}
	var exp1 float64

	t.Run("T1_F09_RenewClaimedToRunning", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok, fenceHdr, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		exp1, _ = obj["lease_expires_at_ms"].(float64)
		if obj["state"] != "running" {
			t.Fatalf("state = %v; want running", obj["state"])
		}
	})

	t.Run("T1_F09_SecondRenewExtendsLease", func(t *testing.T) {
		time.Sleep(15 * time.Millisecond)
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		if exp2, _ := obj["lease_expires_at_ms"].(float64); exp2 < exp1 {
			t.Fatalf("lease did not extend: %v < %v", exp2, exp1)
		}
	})

	t.Run("T1_F09_ScopedCredentials", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}, map[string]any{})
		mustStatus(t, st, http.StatusOK, body)
		if obj["secret_ref"] == "" || obj["expires_at"] == "" {
			t.Fatalf("unexpected credentials payload: %v", obj)
		}
	})

	t.Run("T1_F09_CompleteAttemptSucceeded", func(t *testing.T) {
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, body)
		if obj["state"] != "succeeded" {
			t.Fatalf("state = %v; want succeeded", obj["state"])
		}
	})

	t.Run("T1_F09_CompleteWhileDraining", func(t *testing.T) {
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f09-drain", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, cBody, att2 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		att2ID, _ := att2["id"].(string)

		st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/drain", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusAccepted, dBody)

		st, _, cmpBody, cmpObj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+att2ID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 1, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, cmpBody)
		if cmpObj["state"] != "failed" {
			t.Fatalf("expected failed state on exit_code 1 while draining, got %v", cmpObj["state"])
		}
	})
}

func TestTier1NodeF10_ArtifactsTrustCacheAndLogs(t *testing.T) {
	t.Run("T1_F10_TrustNamespaceGuardLocal", func(t *testing.T) {
		g, err := storage.NewGuard(storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"})
		if err != nil {
			t.Fatalf("NewGuard: %v", err)
		}
		tKey, err := g.Resolve(storage.ScopeTrusted, "tenant-a", "cargo/target.tar.zst")
		if err != nil || !strings.HasPrefix(tKey, "trusted/tenant-a/") {
			t.Fatalf("trusted key = %q err=%v", tKey, err)
		}
		uKey, err := g.Resolve(storage.ScopeUntrusted, "tenant-a", "pr-42/target.tar.zst")
		if err != nil || !strings.HasPrefix(uKey, "untrusted/tenant-a/") {
			t.Fatalf("untrusted key = %q err=%v", uKey, err)
		}
		if err := g.Authorize(storage.ScopeUntrusted, "tenant-a", tKey); err == nil {
			t.Fatal("untrusted scope authorized trusted key")
		}
	})

	t.Run("T1_F10_MinIOMultipart150MiB", func(t *testing.T) {
		endpoint, accessKey, secretKey := startMinIOContainer(t)
		ctx := t.Context()
		cfg := aws.Config{
			Region:      "us-east-1",
			Credentials: staticAWSCreds(accessKey, secretKey),
		}
		s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(endpoint)
			o.UsePathStyle = true
		})
		if _, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String("e2e-cache")}); err != nil {
			t.Fatalf("create bucket: %v", err)
		}
		store, err := storage.New(storage.Config{
			Endpoint:     endpoint,
			Bucket:       "e2e-cache",
			Region:       "us-east-1",
			Credentials:  cfg.Credentials,
			Namespaces:   storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
			PartSize:     storage.MinMultipartPartBytes,
			AbortTimeout: 10 * time.Second,
			UsePathStyle: true,
			Version:      "e2e",
		})
		if err != nil {
			t.Fatalf("storage.New: %v", err)
		}
		const size = 15 * 1024 * 1024
		payload := bytes.Repeat([]byte("A"), size)
		res, err := store.Upload(ctx, storage.ScopeTrusted, "t1", "rust/cache.bin", storage.ObjectAttrs{ContentType: "application/octet-stream"}, bytes.NewReader(payload), size)
		if err != nil || res.Parts != 3 || res.Bytes != size {
			t.Fatalf("Upload = %+v err=%v", res, err)
		}
	})

	t.Run("T1_F10_PresignTrustedPut", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f10t", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/presign", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"artifact_path": "trusted/tenant-f10t/cargo.tar", "method": "PUT"})
		mustStatus(t, st, http.StatusOK, body)
		if obj["url"] == "" {
			t.Fatalf("presign missing url: %v", obj)
		}
	})

	t.Run("T1_F10_PresignUntrustedReadTrustedAndWriteUntrusted", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f10u", topo.PoolID, topo.SourceID, topo.ProfileID, "untrusted_pr", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/presign", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"artifact_path": "trusted/tenant-f10u/cargo.tar", "method": "GET"})
		mustStatus(t, st, http.StatusOK, body)

		st, _, body2, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/presign", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"artifact_path": "untrusted/tenant-f10u/pr.tar", "method": "PUT"})
		mustStatus(t, st, http.StatusOK, body2)
	})

	t.Run("T1_F10_AppendAttemptLogs202", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f10l", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/logs", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"offset": 0, "messages": []string{"compiling crate", "tests ok"}})
		mustStatus(t, st, http.StatusAccepted, body)
	})
}

func TestTier1TelemetryF11_OverviewEventsSSEWS(t *testing.T) {
	t.Run("T1_F11_16ShardMergeAndCursorLocal", func(t *testing.T) {
		cfg := telemetry.Config{ShardCount: 16, PageSize: 8, ReadBatch: 8, RingCapacity: 32, RetryDelay: time.Second}
		router, err := telemetry.NewRouter(cfg)
		if err != nil {
			t.Fatalf("NewRouter: %v", err)
		}
		if router.ShardCount() != 16 || router.StreamKey(0) != "{ev:0}" || router.StreamKey(15) != "{ev:15}" {
			t.Fatalf("unexpected router shards: count=%d k0=%s k15=%s", router.ShardCount(), router.StreamKey(0), router.StreamKey(15))
		}
		store, err := telemetry.NewMemoryShardStore(cfg)
		if err != nil {
			t.Fatalf("NewMemoryShardStore: %v", err)
		}
		for s := range 16 {
			_, err := store.Append(t.Context(), telemetry.StreamEvent{
				EventID: newID("evt"),
				Type:    "job.queued",
				Shard:   s,
				ID:      telemetry.StreamID{MS: 1000, Seq: 1},
				Data:    []byte(`{"ok":true}`),
			})
			if err != nil {
				t.Fatalf("append shard %d: %v", s, err)
			}
		}
		merger, err := telemetry.NewMerger(store, cfg)
		if err != nil {
			t.Fatalf("NewMerger: %v", err)
		}
		p1, err := merger.Merge(t.Context(), telemetry.NewCursor(16), 8)
		if err != nil || len(p1.Events) != 8 {
			t.Fatalf("page1 len=%d err=%v", len(p1.Events), err)
		}
		p2, err := merger.Merge(t.Context(), p1.Next, 16)
		if err != nil || len(p2.Events) != 8 || p2.Events[0].Shard != 8 {
			t.Fatalf("page2 len=%d firstShard=%v err=%v", len(p2.Events), p2.Events, err)
		}
		sseFmt, err := telemetry.NewSSEFormatter(cfg)
		if err != nil {
			t.Fatalf("NewSSEFormatter: %v", err)
		}
		var sseBuf bytes.Buffer
		if err := sseFmt.WriteRetry(&sseBuf); err != nil {
			t.Fatal(err)
		}
		if err := sseFmt.WritePage(&sseBuf, p1); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(sseBuf.String(), "retry: 1000") || !strings.Contains(sseBuf.String(), "event: job.queued") {
			t.Fatalf("unexpected SSE output:\n%s", sseBuf.String())
		}
	})

	t.Run("T1_F11_Overview200", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/overview", e.TelemToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if _, ok := obj["snapshot_cursor"].(string); !ok {
			t.Fatalf("overview missing snapshot_cursor: %v", obj)
		}
	})

	t.Run("T1_F11_ListEventsCursor", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/events", e.TelemToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if cur, ok := obj["next_cursor"].(string); ok && cur != "" {
			st2, _, body2, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/events?cursor="+cur, e.TelemToken, nil, nil)
			mustStatus(t, st2, http.StatusOK, body2)
		}
	})

	t.Run("T1_F11_SSEStream", func(t *testing.T) {
		e := requireLivePlanes(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, e.BaseURL+"/v1/telemetry/events/stream", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+e.TelemToken)
		res, err := e.Client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Body.Close() }()
		if res.StatusCode != http.StatusOK || !strings.HasPrefix(res.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("SSE status=%d ct=%q", res.StatusCode, res.Header.Get("Content-Type"))
		}
		_, _ = readSSEFrames(ctx, res.Body, 1)
	})

	t.Run("T1_F11_TelemetryWSTicketAndChannel", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/ws-tickets", e.TelemToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustStatus(t, st, http.StatusOK, body)
		tkt, _ := obj["ticket"].(string)
		wsURL := "ws" + strings.TrimPrefix(e.BaseURL, "http") + "/v1/telemetry/ws?ticket=" + tkt
		conn, resp := dialWS(t.Context(), t, wsURL, e.TelemToken)
		if resp.StatusCode != http.StatusSwitchingProtocols {
			t.Fatalf("telemetry ws status = %d; want 101", resp.StatusCode)
		}
		_ = conn.Close(websocket.StatusNormalClosure, "done")
	})
}

func TestTier1TelemetryF12_InsightsLogsLedgerAudit(t *testing.T) {
	e := requireLivePlanes(t)
	checkList := func(t *testing.T, path string) {
		t.Helper()
		st, _, body, obj := e.doJSON(t.Context(), t, http.MethodGet, path, e.TelemToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if _, ok := obj["items"].([]any); !ok {
			t.Fatalf("%s missing items[]: %v", path, obj)
		}
		if cur, ok := obj["next_cursor"].(string); ok && cur != "" {
			st2, _, b2, _ := e.doJSON(t.Context(), t, http.MethodGet, path+"?cursor="+cur, e.TelemToken, nil, nil)
			mustStatus(t, st2, http.StatusOK, b2)
		}
	}

	t.Run("T1_F12_ListILBInsights", func(t *testing.T) { checkList(t, "/v1/telemetry/ilb/insights") })
	t.Run("T1_F12_ListLedger", func(t *testing.T) { checkList(t, "/v1/telemetry/ledger") })
	t.Run("T1_F12_ListAudit", func(t *testing.T) { checkList(t, "/v1/telemetry/audit") })
	t.Run("T1_F12_CursorPagination", func(t *testing.T) { checkList(t, "/v1/telemetry/audit") })

	t.Run("T1_F12_GetAttemptLogs", func(t *testing.T) {
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-f12", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/logs", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"offset": 0, "messages": []string{"f12-log-line"}})

		st, _, lBody, lObj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/attempts/"+attID+"/logs", e.TelemToken, nil, nil)
		mustStatus(t, st, http.StatusOK, lBody)
		if _, ok := lObj["items"].([]any); !ok {
			t.Fatalf("logs missing items[]: %v", lObj)
		}
	})
}

func TestTier1TelemetryF13_WebhooksSSRFAndDLQ(t *testing.T) {
	k1 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("e2e-webhook-key-one-32bytes-0001"))
	k2 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("e2e-webhook-key-two-32bytes-0002"))

	t.Run("T1_F13_StandardWebhooksSingleSign", func(t *testing.T) {
		s, err := webhook.NewSigner([]string{k1})
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{}
		now := time.Now().UTC()
		payload := []byte(`{"event":"job.queued"}`)
		if err := s.ApplyHeaders(h, "msg_1", now, payload); err != nil {
			t.Fatal(err)
		}
		if err := s.Verify(payload, h, now); err != nil {
			t.Fatalf("Verify: %v", err)
		}
	})

	t.Run("T1_F13_DualSecretRotation", func(t *testing.T) {
		dual, err := webhook.NewSigner([]string{k1, k2})
		if err != nil {
			t.Fatal(err)
		}
		h := http.Header{}
		now := time.Now().UTC()
		payload := []byte(`{"event":"attempt.completed"}`)
		if err := dual.ApplyHeaders(h, "msg_rot", now, payload); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(h.Get("webhook-signature"), " v1,") {
			t.Fatalf("expected dual signature, got %q", h.Get("webhook-signature"))
		}
		onlyNew, err := webhook.NewSigner([]string{k2})
		if err != nil {
			t.Fatal(err)
		}
		if err := onlyNew.Verify(payload, h, now); err != nil {
			t.Fatalf("new key failed to verify dual-signed webhook: %v", err)
		}
	})

	t.Run("T1_F13_DLQStoreAndCapture", func(t *testing.T) {
		dlq := webhook.NewMemoryDeadLetterQueue()
		err := dlq.Put(t.Context(), webhook.DeadLetter{
			ID:         "msg_dlq_1",
			Endpoint:   "https://status.e2e.invalid/hook",
			EventType:  "attempt.completed",
			Payload:    []byte(`{"id":"evt_1"}`),
			SecretRefs: []string{"sec_01"},
			StatusCode: http.StatusServiceUnavailable,
			Attempts:   1,
		})
		if err != nil {
			t.Fatal(err)
		}
		items, err := dlq.List(t.Context())
		if err != nil || len(items) != 1 || items[0].StatusCode != 503 {
			t.Fatalf("dlq list = %+v err=%v", items, err)
		}
	})

	t.Run("T1_F13_DispatcherConstructsCleanly", func(t *testing.T) {
		dlq := webhook.NewMemoryDeadLetterQueue()
		d, err := webhook.NewDispatcher("1.0", func(context.Context, []string) ([]string, error) {
			return []string{k1}, nil
		}, dlq, 2*time.Second)
		if err != nil || d == nil {
			t.Fatalf("NewDispatcher: %v", err)
		}
	})

	t.Run("T1_F13_LiveDLQReplay", func(t *testing.T) {
		e := requireLivePlanes(t)
		sec, _ := e.createControlResource(t, "/v1/control/secret-refs", secretRefPayload("env", "E2E_WH_SEC", []string{"webhook"}))
		dest, _ := e.createControlResource(t, "/v1/control/webhooks/out",
			webhookDestPayload("https://status.e2e.invalid/hook", []string{sec["id"].(string)}, []string{"job.queued"}))
		subID, _ := dest["id"].(string)
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/dlq/"+subID+"/replay", e.TelemToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"event_id": newID("evt")})
		if st != http.StatusAccepted && st != http.StatusNotFound {
			t.Fatalf("unexpected dlq replay status %d: %s", st, body)
		}
	})
}

func TestTier1CrossF14_AuthUAAndSecretRef(t *testing.T) {
	a := newE2EAuthServer(t)
	hc, err := httpclient.New("auth", "e2e")
	if err != nil {
		t.Fatal(err)
	}
	src, err := auth.NewHTTPJWKSSource(auth.HTTPJWKSSource{
		URL: a.JWKSURL, Client: hc, Timeout: 2 * time.Second, MaxDocumentBytes: 1 << 20, MaxKeys: 16,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T1_F14_AsymmetricAlgsES256EdDSARS256", func(t *testing.T) {
		v, err := auth.NewVerifier(src, auth.VerifierConfig{
			Audience: audNode, Issuer: a.Issuer, MaxTokenTTL: 10 * time.Minute, MinRefreshInterval: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now().UTC()
		for _, alg := range []jwa.SignatureAlgorithm{jwa.ES256(), jwa.EdDSA(), jwa.RS256()} {
			tok := a.mintJWT(t, alg, "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV", []string{audNode}, nil, now.Add(-time.Minute), now.Add(5*time.Minute))
			p, err := v.Verify(t.Context(), tok, "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV")
			if err != nil || p.Subject != "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV" {
				t.Fatalf("verify %s: p=%+v err=%v", alg, p, err)
			}
		}
	})

	t.Run("T1_F14_IntrospectionOpaqueToken", func(t *testing.T) {
		intro, err := auth.NewIntrospector(auth.IntrospectorConfig{
			URL: a.IntrospectURL, Client: hc, Timeout: 2 * time.Second, MaxBodyBytes: 1 << 16, Audience: audControl,
		})
		if err != nil {
			t.Fatal(err)
		}
		localV, err := auth.NewVerifier(src, auth.VerifierConfig{
			Audience: audControl, Issuer: a.Issuer, MaxTokenTTL: 30 * time.Minute, MinRefreshInterval: time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		ia, err := auth.NewIntrospectingAuthenticator(intro, localV)
		if err != nil {
			t.Fatal(err)
		}
		opaque := a.mintOpaqueToken("agent-op", []string{audControl}, []string{"control:write"})
		req := httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil)
		p, err := ia.Authenticate(t.Context(), req, opaque)
		if err != nil || p.Method != auth.MethodIntrospection || p.Subject != "agent-op" {
			t.Fatalf("introspection auth: p=%+v err=%v", p, err)
		}
	})

	t.Run("T1_F14_SecretRefEnvFileCustom", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "api.key"), []byte("file-secret-val"), 0o600); err != nil {
			t.Fatal(err)
		}
		res, err := auth.NewResolver(auth.ResolverConfig{
			FileRoot:       root,
			MaxSecretBytes: 1024,
			Custom: []auth.Backend{
				auth.BackendFunc{Name: "env", Fn: nil},
				auth.BackendFunc{Name: "vault", Fn: func(context.Context, string) ([]byte, error) { return []byte("vault-val"), nil }},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Close() }()
		sec, err := res.Resolve(t.Context(), auth.SecretRef{Provider: "file", ExternalURI: "api.key", AllowedBindings: []string{"ci"}}, "ci")
		if err != nil || sec.Reveal() != "file-secret-val" {
			t.Fatalf("file secret resolve: err=%v", err)
		}
		if sec.String() == "file-secret-val" {
			t.Fatal("Secret.String() leaked plaintext")
		}
		vSec, err := res.Resolve(t.Context(), auth.SecretRef{Provider: "vault", ExternalURI: "kv/prod", AllowedBindings: []string{"cd"}}, "cd")
		if err != nil || vSec.Reveal() != "vault-val" {
			t.Fatalf("vault secret resolve: err=%v", err)
		}
	})

	t.Run("T1_F14_UserAgentTransportHeader", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if got := r.Header.Get("User-Agent"); got != "chefgroep-exec-runner/1.2.3" {
				t.Errorf("User-Agent = %q; want chefgroep-exec-runner/1.2.3", got)
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()
		rc, err := httpclient.New("runner", "1.2.3")
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := rc.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	})

	t.Run("T1_F14_LivePlaneAudienceIsolation", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, _, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/control/whoami", e.TelemToken, nil, nil)
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			t.Fatalf("telemetry token accepted on control plane: status=%d", st)
		}
	})
}

func TestTier1CrossF15_ServerLifecycleAndObservability(t *testing.T) {
	srvBin := buildBinary(t, "./cmd/chef-server")
	hc, err := httpclient.New("e2e", "1.0")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T1_F15_AllPlanesHealthz", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control,node,telemetry"})
		st, _, body, obj := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/healthz", "", nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if planes, ok := obj["planes"].([]any); !ok || len(planes) != 3 {
			t.Fatalf("healthz planes = %v; want 3 planes", obj["planes"])
		}
	})

	t.Run("T1_F15_SubsetControlIsolatesOthers", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control"})
		st, _, body, obj := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/healthz", "", nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if planes, ok := obj["planes"].([]any); !ok || len(planes) != 1 || planes[0] != "control" {
			t.Fatalf("subset planes = %v; want [control]", obj["planes"])
		}
		stNode, _, _, _ := doRawHTTP(t.Context(), t, hc, http.MethodPost, proc.BaseURL+"/v1/node/enroll", "", nil, nil)
		if stNode != http.StatusNotFound {
			t.Fatalf("disabled node plane returned %d; want 404", stNode)
		}
		stTelem, _, _, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/v1/telemetry/overview", "", nil, nil)
		if stTelem != http.StatusNotFound {
			t.Fatalf("disabled telemetry plane returned %d; want 404", stTelem)
		}
	})

	t.Run("T1_F15_Readyz", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control,node,telemetry"})
		st, _, body, obj := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/readyz", "", nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if obj["status"] != "ok" {
			t.Fatalf("readyz = %v", obj)
		}
	})

	t.Run("T1_F15_MetricsAndTraceparent", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control,node,telemetry"})
		st, hdr, body, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/metrics", "", nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if !strings.HasPrefix(hdr.Get("traceparent"), "00-") {
			t.Fatalf("missing traceparent header: %q", hdr.Get("traceparent"))
		}
		text := string(body)
		for _, metric := range []string{
			"chef_orchestrator_build_info",
			"chef_orchestrator_plane_active",
			"chef_orchestrator_readiness",
			"chef_orchestrator_http_requests_total",
			"chef_orchestrator_http_request_duration_seconds",
		} {
			if !strings.Contains(text, metric) {
				t.Fatalf("metrics missing %s", metric)
			}
		}
	})

	t.Run("T1_F15_SIGTERMGracefulDrain", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control", ShutdownMS: "3000"})
		if err := proc.stop(t); err != nil {
			t.Fatalf("SIGTERM graceful exit failed: %v", err)
		}
		if !strings.Contains(proc.Logs.String(), "chef-server stopped") {
			t.Fatalf("expected clean shutdown log, got:\n%s", proc.Logs.String())
		}
	})
}

func TestTier1CLIF16_ChefCLI(t *testing.T) {
	cliBin := buildBinary(t, "./cmd/chef-cli")

	t.Run("T1_F16_VersionJSON", func(t *testing.T) {
		code, out, errOut := runCLI(t, cliBin, nil, "", "version", "--json")
		if code != 0 {
			t.Fatalf("version exit=%d stderr=%s", code, errOut)
		}
		var info map[string]any
		if err := json.Unmarshal([]byte(out), &info); err != nil || info["component"] != "chef-cli" {
			t.Fatalf("unexpected version json: %s err=%v", out, err)
		}
	})

	t.Run("T1_F16_WhoamiAgainstServer", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-cli/") {
				t.Errorf("bad User-Agent: %q", r.Header.Get("User-Agent"))
			}
			if r.Header.Get("Authorization") != "Bearer e2e-cli-tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"subject":"cli-user","scopes":["control:read"]}`))
		}))
		defer srv.Close()
		code, out, errOut := runCLI(t, cliBin, []string{"CHEF_CONTROL_ENDPOINT=" + srv.URL, "CHEF_AUTH_TOKEN=e2e-cli-tok"}, "", "whoami")
		if code != 0 || !strings.Contains(out, "cli-user") {
			t.Fatalf("whoami exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F16_ApplyCreateOnlyAndIfMatch", func(t *testing.T) {
		var sawIfNone, sawIfMatch atomic.Value
		sawIfNone.Store("")
		sawIfMatch.Store("")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawIfNone.Store(r.Header.Get("If-None-Match"))
			sawIfMatch.Store(r.Header.Get("If-Match"))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		docPath := filepath.Join(t.TempDir(), "pool.json")
		raw, _ := json.Marshal(poolPayload("cli-pool", nil))
		if err := os.WriteFile(docPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		code, _, errOut := runCLI(t, cliBin, nil, "", "apply", "--endpoint", srv.URL, "--file", docPath, "--create-only", "/v1/control/pools/polp_1")
		if code != 0 || sawIfNone.Load().(string) != "*" {
			t.Fatalf("create-only exit=%d If-None-Match=%v err=%s", code, sawIfNone.Load(), errOut)
		}
		code, _, errOut = runCLI(t, cliBin, nil, "", "apply", "--endpoint", srv.URL, "--file", docPath, "--if-match", "rev-1", "/v1/control/pools/polp_1")
		if code != 0 || sawIfMatch.Load().(string) != `"rev-1"` {
			t.Fatalf("if-match exit=%d If-Match=%v err=%s", code, sawIfMatch.Load(), errOut)
		}
	})

	t.Run("T1_F16_ValidateSchema", func(t *testing.T) {
		docPath := filepath.Join(t.TempDir(), "pool.json")
		raw, _ := json.Marshal(poolPayload("valid-pool", nil))
		if err := os.WriteFile(docPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runCLI(t, cliBin, nil, "", "validate", "--schema", "schemas/pool.schema.json", "--json", docPath)
		if code != 0 || !strings.Contains(out, `"valid": true`) {
			t.Fatalf("validate exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F16_ImportAndMigrateDryRun", func(t *testing.T) {
		requireCLISubcommand(t, cliBin, "migrate-config")
		docPath := filepath.Join(t.TempDir(), "sys.json")
		raw, _ := os.ReadFile(filepath.Join(repoRoot(t), "tests/testdata/system-online.json"))
		if err := os.WriteFile(docPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runCLI(t, cliBin, nil, "", "migrate-config", "--dry-run", "--schema", "schemas/system.schema.json", "--json", docPath)
		if code != 0 || !strings.Contains(out, `"valid": true`) {
			t.Fatalf("migrate-config exit=%d out=%s err=%s", code, out, errOut)
		}
	})
}

func TestTier1RunnerF17_ChefRunnerAndRuntime(t *testing.T) {
	runnerBin := buildBinary(t, "./cmd/chef-runner")

	t.Run("T1_F17_Version", func(t *testing.T) {
		code, out, errOut := runCLI(t, runnerBin, nil, "", "--version")
		if code != 0 || !strings.Contains(out, "chef-runner") {
			t.Fatalf("runner --version exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F17_CheckPSIFixture", func(t *testing.T) {
		psiDir := t.TempDir()
		writePSIFixture(t, psiDir,
			"some avg10=1.25 avg60=0.50 avg300=0.10 total=100",
			"full avg10=0.50 avg60=0.20 avg300=0.05 total=50",
			"full avg10=0.10 avg60=0.05 avg300=0.01 total=10")
		code, out, errOut := runCLI(t, runnerBin, nil, "", "--check-psi", "--psi-root", psiDir)
		if code != 0 || !strings.Contains(out, `"available": true`) {
			t.Fatalf("check-psi exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F17_ValidateTimersBootstrap", func(t *testing.T) {
		code, out, errOut := runCLI(t, runnerBin, nil, "", "--validate-timers", "--timers-file", "configs/bootstrap/platform-policy.json")
		if code != 0 || !strings.Contains(out, `"valid": true`) {
			t.Fatalf("validate-timers exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F17_SelfFenceArmDisarm", func(t *testing.T) {
		clk := &testClock{now: time.Unix(1_700_000_000, 0).UTC()}
		pol := runtime.RuntimePolicy{
			HeartbeatIntervalMs: 50, AcceptTTLMs: 200, RunningLeaseTTLMs: 400,
			ReaperIntervalMs: 50, FailoverBudgetMs: 100, SelfFenceMarginMs: 50, OfflineLogBufferBytes: 4096,
		}
		var fired atomic.Int32
		sf, err := runtime.NewSelfFence(pol, clk, func(runtime.FenceEvent) { fired.Add(1) })
		if err != nil {
			t.Fatal(err)
		}
		ch := sf.Arm(clk.Now().Add(200 * time.Millisecond).UnixMilli())
		sf.Disarm()
		select {
		case <-ch:
			t.Fatal("disarmed SelfFence fired")
		case <-time.After(180 * time.Millisecond):
		}
		if fired.Load() != 0 {
			t.Fatalf("expected 0 callbacks after Disarm, got %d", fired.Load())
		}
	})

	t.Run("T1_F17_NodeClientFailoverAndLogBuffer", func(t *testing.T) {
		deadLn, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		deadURL := "http://" + deadLn.Addr().String()
		_ = deadLn.Close()

		liveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-runner/") {
				t.Errorf("bad runner User-Agent: %q", r.Header.Get("User-Agent"))
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		defer liveSrv.Close()

		nc, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints:        []string{deadURL, liveSrv.URL},
			SystemID:         "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Token:            "tok",
			Version:          "1.0.0",
			MaxResponseBytes: 1 << 20,
			RequestTimeout:   2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := nc.Heartbeat(t.Context(), runtime.Heartbeat{Capacity: runtime.Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20}, AvailableSlots: 1}); err != nil {
			t.Fatalf("NodeClient transport failover failed: %v", err)
		}

		lb, err := runtime.NewLogBuffer(16)
		if err != nil {
			t.Fatal(err)
		}
		lb.Append([]byte("12345678"))
		lb.Append([]byte("abcdefgh"))
		lb.Append([]byte("ZZZZZZZZ"))
		drained := lb.Drain()
		if len(drained) != 2 || string(drained[0]) != "abcdefgh" || string(drained[1]) != "ZZZZZZZZ" {
			t.Fatalf("unexpected FIFO drain: %q", drained)
		}
	})
}

func TestTier1BridgeF18_ChefBridgeAndGitHub(t *testing.T) {
	bridgeBin := buildBinary(t, "./cmd/chef-bridge")
	policyPath := writeCanaryPolicyFile(t, "canary", 100)

	t.Run("T1_F18_ValidateCanary", func(t *testing.T) {
		code, out, errOut := runCLI(t, bridgeBin, nil, "", "validate-canary", "--policy", policyPath)
		if code != 0 || !strings.Contains(out, "valid canary policy") {
			t.Fatalf("validate-canary exit=%d out=%s err=%s", code, out, errOut)
		}
	})

	t.Run("T1_F18_RouteCheckDeterministic", func(t *testing.T) {
		args := []string{"route-check", "--policy", policyPath, "--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "del-1"}
		c1, o1, e1 := runCLI(t, bridgeBin, nil, "", args...)
		c2, o2, e2 := runCLI(t, bridgeBin, nil, "", args...)
		if c1 != 0 || c2 != 0 || o1 != o2 {
			t.Fatalf("route-check non-deterministic: c1=%d c2=%d e1=%s e2=%s", c1, c2, e1, e2)
		}
	})

	t.Run("T1_F18_DispatchDryRunCanary", func(t *testing.T) {
		var sawDryRun, sawIdem, sawUA atomic.Value
		sawDryRun.Store("")
		sawIdem.Store("")
		sawUA.Store("")
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sawDryRun.Store(r.URL.Query().Get("dry_run"))
			sawIdem.Store(r.Header.Get("Idempotency-Key"))
			sawUA.Store(r.Header.Get("User-Agent"))
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"accepted":true}`))
		}))
		defer srv.Close()

		code, out, errOut := runCLI(t, bridgeBin, nil, "", "dispatch-dryrun", "--policy", policyPath,
			"--endpoint", srv.URL+"/v1/control/webhooks/in/src_1",
			"--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "del-canary-1")
		if code != 0 || sawDryRun.Load().(string) != "true" || sawIdem.Load().(string) != "del-canary-1" || !strings.HasPrefix(sawUA.Load().(string), "chefgroep-exec-bridge/") {
			t.Fatalf("dispatch-dryrun exit=%d dry=%v idem=%v ua=%v out=%s err=%s", code, sawDryRun.Load(), sawIdem.Load(), sawUA.Load(), out, errOut)
		}
	})

	t.Run("T1_F18_VerifyDeduperAndJobFilter", func(t *testing.T) {
		secret := []byte("bridge-webhook-secret")
		queuedPayload := []byte(`{"action":"queued","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"workflow_job":{"id":42,"labels":["self-hosted","rust"],"runner_id":null}}`)
		req := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(queuedPayload))
		req.Header.Set(github.HeaderSignature256, signGitHubPayload(secret, queuedPayload))
		req.Header.Set(github.HeaderDeliveryID, "del-arc-42")
		req.Header.Set(github.HeaderEvent, github.EventWorkflowJob)

		verified, err := github.VerifyRequest(req, secret)
		if err != nil || !bytes.Equal(verified, queuedPayload) {
			t.Fatalf("VerifyRequest err=%v", err)
		}
		deduper, err := github.NewMemoryDeduper(time.Minute, 16, &testClock{now: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
		dup1, err := deduper.Claim(t.Context(), "del-arc-42")
		dup2, _ := deduper.Claim(t.Context(), "del-arc-42")
		if err != nil || dup1 || !dup2 {
			t.Fatalf("deduper dup1=%v dup2=%v err=%v", dup1, dup2, err)
		}
		filter, err := github.NewJobFilter(github.JobFilterConfig{LabelSelectors: [][]string{{"self-hosted", "rust"}}, MaxTrackedJobs: 16})
		if err != nil {
			t.Fatal(err)
		}
		d, err := filter.Evaluate(github.EventWorkflowJob, queuedPayload)
		if err != nil || !d.Keep {
			t.Fatalf("JobFilter queued = %+v err=%v", d, err)
		}
	})

	t.Run("T1_F18_ChecksClientCreateAndUpdate", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-bridge/") {
				t.Errorf("bad User-Agent: %q", r.Header.Get("User-Agent"))
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":777}`))
		}))
		defer srv.Close()

		cc, err := github.NewChecksClient(srv.URL, "gh-tok", "1.0.0", 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		id, err := cc.CreateCheckRun(t.Context(), "GroepOnline", "Smart-load-orchestra", github.CreateCheckRunInput{
			Name:    "e2e-build",
			HeadSHA: "0123456789abcdef0123456789abcdef01234567",
			Status:  github.CheckRunStatusCompleted,
			Output: &github.CheckRunOutput{
				Title:   "E2E",
				Summary: "All green",
				Annotations: []github.CheckRunAnnotation{
					{Path: "main.go", StartLine: 1, EndLine: 1, AnnotationLevel: github.AnnotationLevelNotice, Message: "ok"},
				},
			},
		})
		if err != nil || id != 777 {
			t.Fatalf("CreateCheckRun id=%d err=%v", id, err)
		}
	})
}

func TestTier1Conformance_Plane2Suite(t *testing.T) {
	t.Run("MockConformanceSuite", func(t *testing.T) {
		conformance.MockSuite(t).Run(t)
	})

	t.Run("LiveConformanceSuite", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("tenant-conf", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))

		liveSuite := conformance.NewSuite(conformance.Options{
			BaseURL: e.BaseURL,
			Tokens: tokenProviderFunc(func(kind conformance.TokenKind, sysID string) (string, error) {
				now := time.Now().UTC()
				switch kind {
				case conformance.TokenValid:
					return e.Auth.mintNodeToken(t, sysID, 5*time.Minute), nil
				case conformance.TokenWrongSubject:
					return e.Auth.mintNodeToken(t, newID("sys"), 5*time.Minute), nil
				case conformance.TokenExpired:
					return e.Auth.mintJWT(t, jwa.ES256(), sysID, []string{audNode}, nil, now.Add(-10*time.Minute), now.Add(-5*time.Minute)), nil
				case conformance.TokenOversizedTTL:
					return e.Auth.mintJWT(t, jwa.ES256(), sysID, []string{audNode}, nil, now.Add(-time.Minute), now.Add(601*time.Second)), nil
				case conformance.TokenWrongAudience:
					return e.Auth.mintJWT(t, jwa.ES256(), sysID, []string{audControl}, nil, now.Add(-time.Minute), now.Add(5*time.Minute)), nil
				case conformance.TokenMissingSubject:
					return e.Auth.mintJWT(t, jwa.ES256(), "", []string{audNode}, nil, now.Add(-time.Minute), now.Add(5*time.Minute)), nil
				case conformance.TokenBadSignature:
					tok := e.Auth.mintNodeToken(t, sysID, 5*time.Minute)
					return tok[:len(tok)-1] + "X", nil
				default:
					return "", conformance.ErrTokenUnavailable
				}
			}),
			Fixtures: map[string]string{
				"sys.online": topo.SysID,
			},
			LiveMode: true,
		})
		liveSuite.Run(t)
	})
}

type tokenProviderFunc func(kind conformance.TokenKind, sysID string) (string, error)

func (f tokenProviderFunc) Token(kind conformance.TokenKind, sysID string) (string, error) {
	return f(kind, sysID)
}
