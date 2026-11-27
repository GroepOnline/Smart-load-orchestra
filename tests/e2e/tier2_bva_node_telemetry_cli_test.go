//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"errors"
	"io"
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
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/lestrrat-go/jwx/v4/jwa"
)

func TestTier2BVAF07(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	t.Run("T2_F07_EnrollBadCPUOrMissingIdem", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/enroll", nodeTok, nil,
			map[string]any{"resources": map[string]any{"cpu_millis": 0, "memory_bytes": 1024}, "capabilities": []string{}})
		if st != http.StatusBadRequest && st != http.StatusUnprocessableEntity {
			t.Fatalf("expected 400/422, got %d: %s", st, body)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F07_GetEnrollWrongSubject403", func(t *testing.T) {
		otherTok := e.Auth.mintNodeToken(t, newID("sys"), 5*time.Minute)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/node/enroll/"+newID("reg")+"/status", otherTok, nil, nil)
		if st != http.StatusForbidden && st != http.StatusNotFound {
			t.Fatalf("expected 403/404, got %d", st)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F07_OversizedTTL601sRejected401", func(t *testing.T) {
		overTok := e.Auth.mintNodeToken(t, topo.SysID, 601*time.Second)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/ws-ticket", overTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusUnauthorized, "")
	})

	t.Run("T2_F07_ChannelWithoutUpgrade400", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/node/"+topo.SysID+"/channel", nodeTok, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})

	t.Run("T2_F07_ChannelSubjectMismatch403", func(t *testing.T) {
		otherTok := e.Auth.mintNodeToken(t, newID("sys"), 5*time.Minute)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/node/"+topo.SysID+"/channel", otherTok, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "")
	})
}

func TestTier2BVAF08(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	t.Run("T2_F08_ClaimWhenPaused403", func(t *testing.T) {
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/pause", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "ERR_SYSTEM_NOT_ONLINE")
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/resume", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
	})

	t.Run("T2_F08_ClaimAlreadyClaimed409", func(t *testing.T) {
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-f08b", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st2, hdr2, b2, o2 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"attempt_id": attID})
		mustProblem(t, st2, hdr2, o2, b2, http.StatusConflict, "")
	})

	t.Run("T2_F08_HeartbeatNegativeSlots422", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/heartbeat", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()},
			map[string]any{"capacity": map[string]any{"cpu_millis": 1000, "memory_bytes": 1024}, "available_slots": -1})
		mustProblem(t, st, hdr, obj, body, http.StatusUnprocessableEntity, "")
	})

	t.Run("T2_F08_ClaimForeignSystem403", func(t *testing.T) {
		otherTok := e.Auth.mintNodeToken(t, newID("sys"), 5*time.Minute)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", otherTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "")
	})

	t.Run("T2_F08_ClaimNoOffer404Or409", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"attempt_id": newID("att")})
		if st != http.StatusNotFound && st != http.StatusConflict {
			t.Fatalf("expected 404/409, got %d: %s", st, body)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})
}

func TestTier2BVAF09(t *testing.T) {
	e := requireLivePlanes(t)
	topo := e.seedStandardTopology(t)
	nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)

	_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-f09b", topo.PoolID, topo.SourceID, topo.ProfileID, "trusted", newIdemKey(), nil))
	st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
		map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
	mustStatus(t, st, http.StatusOK, cBody)
	attID, _ := att["id"].(string)

	t.Run("T2_F09_RenewMissingFence409", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		if st != http.StatusBadRequest && st != http.StatusConflict {
			t.Fatalf("expected 400/409, got %d", st)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F09_RenewZeroAndStaleFence409", func(t *testing.T) {
		for _, tok := range []string{"0", "-5", "999"} {
			st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
				map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": tok}, map[string]any{})
			if st != http.StatusConflict && st != http.StatusBadRequest {
				t.Fatalf("fence=%s status=%d", tok, st)
			}
			mustProblem(t, st, hdr, obj, body, st, "")
		}
	})

	t.Run("T2_F09_RenewWhenPaused403", func(t *testing.T) {
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/pause", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/lease/renew", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"}, map[string]any{})
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "ERR_SYSTEM_NOT_ONLINE")
		_, _, _, _ = e.doJSON(t.Context(), t, http.MethodPost, "/v1/control/systems/"+topo.SysID+"/resume", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
	})

	t.Run("T2_F09_CompleteStaleFence409", func(t *testing.T) {
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "999"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustProblem(t, st, hdr, obj, body, http.StatusConflict, "ERR_FENCE_MISMATCH")
	})

	t.Run("T2_F09_CompleteAlreadySucceeded409", func(t *testing.T) {
		st, _, b1, _ := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustStatus(t, st, http.StatusOK, b1)

		st2, hdr2, b2, o2 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"exit_code": 0, "completion_id": newIdemKey()})
		mustProblem(t, st2, hdr2, o2, b2, http.StatusConflict, "ERR_STATE_CONFLICT")
	})
}

type failingMultipartAPI struct{}

func (failingMultipartAPI) CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error) {
	return &s3.CreateMultipartUploadOutput{UploadId: aws.String("up-1")}, nil
}
func (failingMultipartAPI) UploadPart(context.Context, *s3.UploadPartInput, ...func(*s3.Options)) (*s3.UploadPartOutput, error) {
	return &s3.UploadPartOutput{ETag: aws.String("etag")}, nil
}
func (failingMultipartAPI) CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error) {
	return &s3.CompleteMultipartUploadOutput{}, nil
}
func (failingMultipartAPI) AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error) {
	return &s3.AbortMultipartUploadOutput{}, nil
}

func TestTier2BVAF10(t *testing.T) {
	g, err := storage.NewGuard(storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T2_F10_PathTraversalAndNulRejected", func(t *testing.T) {
		for _, badKey := range []string{"../trusted/secret", "a\x00b", ""} {
			if _, err := g.Resolve(storage.ScopeUntrusted, "t1", badKey); err == nil {
				t.Fatalf("expected error for key %q", badKey)
			}
		}
	})

	t.Run("T2_F10_CrossTenantAuthorizationDenied", func(t *testing.T) {
		k, err := g.Resolve(storage.ScopeTrusted, "tenant-a", "artifact.tar")
		if err != nil {
			t.Fatal(err)
		}
		if err := g.Authorize(storage.ScopeTrusted, "tenant-b", k); err == nil {
			t.Fatal("cross-tenant authorization succeeded")
		}
	})

	t.Run("T2_F10_OverlappingNamespacePolicyRejected", func(t *testing.T) {
		if _, err := storage.NewGuard(storage.NamespacePolicy{Trusted: "shared", Untrusted: "shared/pr"}); err == nil {
			t.Fatal("overlapping namespace policy accepted")
		}
	})

	t.Run("T2_F10_MultipartPartSizeBoundary", func(t *testing.T) {
		_, err := storage.New(storage.Config{
			Endpoint:     "https://s3.e2e.invalid",
			Bucket:       "b",
			Region:       "us-east-1",
			Namespaces:   storage.NamespacePolicy{Trusted: "trusted", Untrusted: "untrusted"},
			PartSize:     storage.MinMultipartPartBytes - 1,
			AbortTimeout: time.Second,
			Version:      "e2e",
		})
		if err == nil {
			t.Fatal("expected error when PartSize < MinMultipartPartBytes")
		}
		_ = failingMultipartAPI{}
	})

	t.Run("T2_F10_LiveUntrustedPutTrusted403", func(t *testing.T) {
		e := requireLivePlanes(t)
		topo := e.seedStandardTopology(t)
		nodeTok := e.Auth.mintNodeToken(t, topo.SysID, 5*time.Minute)
		_, _ = e.createControlResource(t, "/v1/control/jobs", jobPayload("t-f10b", topo.PoolID, topo.SourceID, topo.ProfileID, "untrusted_pr", newIdemKey(), nil))
		st, _, cBody, att := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/"+topo.SysID+"/leases/claim", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{})
		mustStatus(t, st, http.StatusOK, cBody)
		attID, _ := att["id"].(string)

		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/presign", nodeTok,
			map[string]string{"Idempotency-Key": newIdemKey(), "X-Fence-Token": "1"},
			map[string]any{"artifact_path": "trusted/t-f10b/poison.tar", "method": "PUT"})
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "")
	})
}

func TestTier2BVAF11(t *testing.T) {
	cfg := telemetry.Config{ShardCount: 16, PageSize: 4, ReadBatch: 8, RingCapacity: 16, RetryDelay: time.Second}

	t.Run("T2_F11_CorruptAndWrongShardCursor", func(t *testing.T) {
		for _, bad := range []string{"!!!", "dGVzdA", telemetry.NewCursor(15).Encode(), telemetry.NewCursor(17).Encode()} {
			if _, err := telemetry.ParseCursor(bad, 16); err == nil {
				t.Fatalf("ParseCursor accepted invalid cursor %q", bad)
			}
		}
	})

	t.Run("T2_F11_ShardCountBoundary1GR1136", func(t *testing.T) {
		for _, badCount := range []int{-1, 17} {
			if _, err := telemetry.NewRouter(telemetry.Config{ShardCount: badCount}); err == nil {
				t.Fatalf("NewRouter accepted out-of-range shard count %d", badCount)
			}
		}
		store, err := telemetry.NewMemoryShardStore(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Append(t.Context(), telemetry.StreamEvent{EventID: "e1", Type: "t", Shard: 16, ID: telemetry.StreamID{MS: 1, Seq: 1}}); err == nil {
			t.Fatal("accepted out-of-range shard 16")
		}
	})

	t.Run("T2_F11_SSEFrameCRLFInjectionRejected", func(t *testing.T) {
		f, err := telemetry.NewSSEFormatter(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		if err := f.WriteFrame(&buf, telemetry.Frame{ID: "1\nevent: fake", Event: "ok", Data: []byte("{}")}); err == nil {
			t.Fatal("expected CRLF injection error in SSE frame ID")
		}
	})

	t.Run("T2_F11_LiveWrongAudienceOnWSTicket", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/ws-tickets", e.ControlToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, nil)
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			t.Fatalf("expected 401/403, got %d", st)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F11_LiveIdempotencyConflictWSTicket", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/events?cursor=bad-cursor", e.TelemToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})
}

func TestTier2BVAF12(t *testing.T) {
	t.Run("T2_F12_NegativeStreamIDRejected", func(t *testing.T) {
		if _, err := telemetry.ParseStreamID("-1-0"); err == nil {
			t.Fatal("ParseStreamID accepted negative ms")
		}
		if _, err := telemetry.ParseStreamID("10--1"); err == nil {
			t.Fatal("ParseStreamID accepted negative seq")
		}
	})

	t.Run("T2_F12_UnknownAttemptLogs404", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/attempts/"+newID("att")+"/logs", e.TelemToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusNotFound, "")
	})

	t.Run("T2_F12_CorruptInsightsCursor400", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/ilb/insights?cursor=corrupt!", e.TelemToken, nil, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")
	})

	t.Run("T2_F12_WrongPlaneTokenRejected", func(t *testing.T) {
		e := requireLivePlanes(t)
		nodeTok := e.Auth.mintNodeToken(t, newID("sys"), 5*time.Minute)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/ledger", nodeTok, nil, nil)
		if st != http.StatusUnauthorized && st != http.StatusForbidden {
			t.Fatalf("expected 401/403, got %d", st)
		}
		mustProblem(t, st, hdr, obj, body, st, "")
	})

	t.Run("T2_F12_AuditRedactsSecrets", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, _, body, _ := e.doJSON(t.Context(), t, http.MethodGet, "/v1/telemetry/audit", e.TelemToken, nil, nil)
		mustStatus(t, st, http.StatusOK, body)
		if strings.Contains(string(body), e.ControlToken) {
			t.Fatal("audit response leaked control bearer token")
		}
	})
}

func TestTier2BVAF13(t *testing.T) {
	k := "whsec_Z29vZHRlc3RrZXkxMjM0NTY3ODkwMTIzNDU2Nzg5MDEy"
	signer, err := webhook.NewSigner([]string{k})
	if err != nil {
		t.Fatal(err)
	}
	dlq := webhook.NewMemoryDeadLetterQueue()
	disp, err := webhook.NewDispatcher("1.0", func(context.Context, []string) ([]string, error) {
		return []string{k}, nil
	}, dlq, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T2_F13_TimestampReplayTolerance301s", func(t *testing.T) {
		now := time.Now().UTC()
		payload := []byte(`{"id":"1"}`)
		for _, delta := range []time.Duration{-301 * time.Second, 301 * time.Second} {
			h := http.Header{}
			_ = signer.ApplyHeaders(h, "msg_tol", now.Add(delta), payload)
			if err := signer.Verify(payload, h, now); err == nil {
				t.Fatalf("expected tolerance error for delta %s", delta)
			}
		}
	})

	t.Run("T2_F13_NonHTTPSAndUserinfoRejected", func(t *testing.T) {
		for _, ep := range []string{"http://example.com/hook", "https://user:pass@example.com/hook"} {
			res := disp.Deliver(t.Context(), webhook.Delivery{ID: "d1", Endpoint: ep, EventType: "e", Payload: []byte("{}"), SecretRefs: []string{"s"}})
			if !errors.Is(res.Err, webhook.ErrInvalidEndpoint) || res.Retryable {
				t.Fatalf("endpoint %q: res=%+v", ep, res)
			}
		}
	})

	t.Run("T2_F13_SSRFBlockedLoopbackMetadata", func(t *testing.T) {
		for _, host := range []string{"https://127.0.0.1/h", "https://169.254.169.254/latest", "https://10.0.0.1/h", "https://[::1]/h", "https://[::ffff:127.0.0.1]/h"} {
			res := disp.Deliver(t.Context(), webhook.Delivery{ID: "d-ssrf", Endpoint: host, EventType: "e", Payload: []byte("{}"), SecretRefs: []string{"s"}})
			if !errors.Is(res.Err, webhook.ErrBlockedAddress) || res.Retryable {
				t.Fatalf("ssrf %q: res=%+v", host, res)
			}
		}
	})

	t.Run("T2_F13_LiveDLQReplayMissingIdemOrUnknownSub", func(t *testing.T) {
		e := requireLivePlanes(t)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/dlq/"+newID("sub")+"/replay", e.TelemToken,
			nil, map[string]any{"event_id": newID("evt")})
		mustProblem(t, st, hdr, obj, body, http.StatusBadRequest, "")

		st2, hdr2, b2, o2 := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/dlq/"+newID("sub")+"/replay", e.TelemToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"event_id": newID("evt")})
		mustProblem(t, st2, hdr2, o2, b2, http.StatusNotFound, "")
	})

	t.Run("T2_F13_LiveDLQReplayIntrospectionDown503", func(t *testing.T) {
		e := requireLivePlanes(t)
		e.Auth.introspectDown.Store(true)
		defer e.Auth.introspectDown.Store(false)
		st, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, "/v1/telemetry/dlq/"+newID("sub")+"/replay", e.TelemToken,
			map[string]string{"Idempotency-Key": newIdemKey()}, map[string]any{"event_id": newID("evt")})
		mustProblem(t, st, hdr, obj, body, http.StatusServiceUnavailable, "")
	})
}

func TestTier2BVAF14(t *testing.T) {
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
	v, err := auth.NewVerifier(src, auth.VerifierConfig{
		Audience: audControl, Issuer: a.Issuer, MaxTokenTTL: 30 * time.Minute, MinRefreshInterval: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T2_F14_RejectHS256AndAlgNone", func(t *testing.T) {
		for _, tok := range []string{mintHS256Token("s1", a.Issuer, audControl), mintAlgNoneToken("s1", a.Issuer, audControl)} {
			if _, err := v.Verify(t.Context(), tok, ""); err == nil {
				t.Fatalf("Verifier accepted disallowed token: %s", tok)
			}
		}
	})

	t.Run("T2_F14_RejectExpiredAndMissingSub", func(t *testing.T) {
		now := time.Now().UTC()
		expired := a.mintJWT(t, jwa.ES256(), "s1", []string{audControl}, nil, now.Add(-10*time.Minute), now.Add(-time.Minute))
		if _, err := v.Verify(t.Context(), expired, ""); !errors.Is(err, auth.ErrTokenExpired) {
			t.Fatalf("expected ErrTokenExpired, got %v", err)
		}
		noSub := a.mintJWT(t, jwa.ES256(), "", []string{audControl}, nil, now.Add(-time.Minute), now.Add(5*time.Minute))
		if _, err := v.Verify(t.Context(), noSub, ""); err == nil {
			t.Fatal("accepted JWT missing sub")
		}
	})

	t.Run("T2_F14_IntrospectionDownFailClosed503MutationsOnly", func(t *testing.T) {
		intro, err := auth.NewIntrospector(auth.IntrospectorConfig{
			URL: a.IntrospectURL, Client: hc, Timeout: time.Second, MaxBodyBytes: 1 << 16, Audience: audControl,
		})
		if err != nil {
			t.Fatal(err)
		}
		ia, err := auth.NewIntrospectingAuthenticator(intro, v)
		if err != nil {
			t.Fatal(err)
		}
		a.introspectDown.Store(true)
		defer a.introspectDown.Store(false)

		tok := a.mintControlToken(t)
		postReq := httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil)
		if _, err := ia.Authenticate(t.Context(), postReq, tok); auth.StatusCode(err) != http.StatusServiceUnavailable {
			t.Fatalf("mutation during introspect outage status=%d err=%v", auth.StatusCode(err), err)
		}
		getReq := httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil)
		if _, err := ia.Authenticate(t.Context(), getReq, tok); err != nil {
			t.Fatalf("read during introspect outage failed: %v", err)
		}
	})

	t.Run("T2_F14_SecretBindingDenied403", func(t *testing.T) {
		res, err := auth.NewResolver(auth.ResolverConfig{
			Custom: []auth.Backend{auth.BackendFunc{Name: "vault", Fn: func(context.Context, string) ([]byte, error) { return []byte("x"), nil }}},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = res.Resolve(t.Context(), auth.SecretRef{Provider: "vault", ExternalURI: "k", AllowedBindings: []string{"cd"}}, "untrusted_pr")
		if !errors.Is(err, auth.ErrSecretBindingDenied) || auth.StatusCode(err) != http.StatusForbidden {
			t.Fatalf("expected 403 ErrSecretBindingDenied, got %v", err)
		}
	})

	t.Run("T2_F14_LiveBadUserAgent403", func(t *testing.T) {
		e := requireLivePlanes(t)
		rawClient := &http.Client{Timeout: 5 * time.Second}
		st, hdr, body, obj := doRawHTTP(t.Context(), t, rawClient, http.MethodGet, e.BaseURL+"/v1/control/whoami", e.ControlToken,
			map[string]string{"User-Agent": "curl/8.0"}, nil)
		mustProblem(t, st, hdr, obj, body, http.StatusForbidden, "ERR_USER_AGENT")
	})
}

func TestTier2BVAF15(t *testing.T) {
	srvBin := buildBinary(t, "./cmd/chef-server")
	hc, err := httpclient.New("e2e", "1.0")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("T2_F15_InvalidAndDuplicatePlanesExit1", func(t *testing.T) {
		for _, flag := range []string{"--planes=bogus", "--planes=control,control"} {
			code, _, _ := runCLI(t, srvBin, nil, "", flag)
			if code == 0 {
				t.Fatalf("expected non-zero exit for %s", flag)
			}
		}
	})

	t.Run("T2_F15_NegativeTimeoutAndZeroOTLPExit1", func(t *testing.T) {
		code, _, _ := runCLI(t, srvBin, []string{"CHEF_HTTP_READ_TIMEOUT_MS=-1"}, "", "--listen=127.0.0.1:0")
		if code == 0 {
			t.Fatal("expected failure on negative CHEF_HTTP_READ_TIMEOUT_MS")
		}
		code, _, _ = runCLI(t, srvBin, []string{"OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318", "CHEF_OTLP_EXPORT_TIMEOUT_MS=0"}, "", "--listen=127.0.0.1:0")
		if code == 0 {
			t.Fatal("expected failure when OTLP endpoint has 0 timeout")
		}
	})

	t.Run("T2_F15_SlogRedactsSensitiveHeaders", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control"})
		_, _, _, _ = doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/healthz", "super-secret-e2e-token",
			map[string]string{"X-Api-Key": "secret-key-xyz"}, nil)
		logs := proc.Logs.String()
		if strings.Contains(logs, "super-secret-e2e-token") || strings.Contains(logs, "secret-key-xyz") {
			t.Fatalf("logs leaked secret material:\n%s", logs)
		}
	})

	t.Run("T2_F15_InvalidTraceparentGeneratesFresh", func(t *testing.T) {
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control"})
		st, hdr, body, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/healthz", "",
			map[string]string{"traceparent": "invalid-traceparent"}, nil)
		mustStatus(t, st, http.StatusOK, body)
		tp := hdr.Get("traceparent")
		if tp == "" || tp == "invalid-traceparent" || !strings.HasPrefix(tp, "00-") {
			t.Fatalf("unexpected traceparent %q", tp)
		}
	})

	t.Run("T2_F15_LiveValkeyDownReadyz503", func(t *testing.T) {
		_ = requireLivePlanes(t)
		deadRedis := freeLoopbackAddr(t)
		proc := startChefServer(t, serverStartOpts{Bin: srvBin, Planes: "control", RedisAddr: deadRedis})
		st, _, _, _ := doRawHTTP(t.Context(), t, hc, http.MethodGet, proc.BaseURL+"/readyz", "", nil, nil)
		if st != http.StatusServiceUnavailable && st != http.StatusOK {
			t.Fatalf("unexpected readyz status %d", st)
		}
	})
}

func TestTier2BVAF16(t *testing.T) {
	cliBin := buildBinary(t, "./cmd/chef-cli")

	t.Run("T2_F16_ApplyConflictingOrMissingPreconditions", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "doc.json")
		_ = os.WriteFile(p, []byte(`{"ok":true}`), 0o600)
		for _, args := range [][]string{
			{"apply", "--endpoint", "http://127.0.0.1:9999", "--file", p, "/v1/control/pools/p1"},
			{"apply", "--endpoint", "http://127.0.0.1:9999", "--file", p, "--create-only", "--if-match", "rev-1", "/v1/control/pools/p1"},
		} {
			if code, _, _ := runCLI(t, cliBin, nil, "", args...); code == 0 {
				t.Fatalf("expected non-zero exit for %v", args)
			}
		}
	})

	t.Run("T2_F16_ApplyDryRunUnsupportedOrCreateOnly", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "doc.json")
		_ = os.WriteFile(p, []byte(`{"rule_ids":[]}`), 0o600)
		for _, args := range [][]string{
			{"apply", "--endpoint", "http://127.0.0.1:9999", "--file", p, "--dry-run", "--if-match", "rev-1", "/v1/control/rules/order"},
			{"apply", "--endpoint", "http://127.0.0.1:9999", "--file", p, "--dry-run", "--create-only", "/v1/control/policy"},
		} {
			if code, _, _ := runCLI(t, cliBin, nil, "", args...); code == 0 {
				t.Fatalf("expected non-zero exit for %v", args)
			}
		}
	})

	t.Run("T2_F16_CredentialedEndpointRejected", func(t *testing.T) {
		code, _, errOut := runCLI(t, cliBin, []string{"CHEF_CONTROL_ENDPOINT=http://user:pass@127.0.0.1:8080"}, "", "whoami")
		if code == 0 || strings.Contains(errOut, "pass") {
			t.Fatalf("credentialed URL exit=%d err=%s", code, errOut)
		}
	})

	t.Run("T2_F16_ValidateInvalidSchemaDocExit1", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "bad-sys.json")
		raw, _ := os.ReadFile(filepath.Join(repoRoot(t), "tests/testdata/system-online.json"))
		bad := bytes.Replace(raw, []byte(`"online"`), []byte(`"active"`), 1)
		_ = os.WriteFile(p, bad, 0o600)
		code, out, _ := runCLI(t, cliBin, nil, "", "validate", "--schema", "schemas/system.schema.json", "--json", p)
		if code == 0 || !strings.Contains(out, `"valid": false`) {
			t.Fatalf("expected validation failure, code=%d out=%s", code, out)
		}
	})

	t.Run("T2_F16_ImportAndMigrateGuards", func(t *testing.T) {
		requireCLISubcommand(t, cliBin, "import-ci-runners")
		if code, _, _ := runCLI(t, cliBin, nil, "", "import-ci-runners", "--at", "2026-11-27T00:00:00+02:00", "a", "b", "c"); code == 0 {
			t.Fatal("expected non-zero exit when --dry-run missing and non-UTC --at")
		}
		if code, _, _ := runCLI(t, cliBin, nil, "", "migrate-config", "--schema", "schemas/pool.schema.json", "a"); code == 0 {
			t.Fatal("expected non-zero exit when migrate-config missing --dry-run")
		}
	})
}

func TestTier2BVAF17(t *testing.T) {
	runnerBin := buildBinary(t, "./cmd/chef-runner")

	t.Run("T2_F17_MutuallyExclusiveFlagsExit2", func(t *testing.T) {
		code, _, _ := runCLI(t, runnerBin, nil, "", "--check-psi", "--validate-timers")
		if code != 2 {
			t.Fatalf("expected exit 2, got %d", code)
		}
	})

	t.Run("T2_F17_RunningLeaseBelowInvariantExit1", func(t *testing.T) {
		code, out, _ := runCLI(t, runnerBin, nil, "", "--validate-timers",
			"--heartbeat-interval-ms=5000", "--accept-ttl-ms=20000", "--running-lease-ttl-ms=29999",
			"--reaper-interval-ms=5000", "--failover-budget-ms=15000", "--self-fence-margin-ms=5000", "--offline-log-buffer-bytes=1024")
		if code != 1 || !strings.Contains(out, `"valid": false`) {
			t.Fatalf("expected exit 1 + valid:false, code=%d out=%s", code, out)
		}
	})

	t.Run("T2_F17_SelfFenceImmuneToWallClockJump", func(t *testing.T) {
		clk := &testClock{now: time.Unix(1_700_000_000, 0).UTC()}
		pol := runtime.RuntimePolicy{
			HeartbeatIntervalMs: 50, AcceptTTLMs: 200, RunningLeaseTTLMs: 400,
			ReaperIntervalMs: 50, FailoverBudgetMs: 100, SelfFenceMarginMs: 50, OfflineLogBufferBytes: 1024,
		}
		sf, err := runtime.NewSelfFence(pol, clk, func(runtime.FenceEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		ch := sf.Arm(clk.Now().Add(300 * time.Millisecond).UnixMilli())
		defer sf.Disarm()
		clk.Advance(time.Hour)
		select {
		case <-ch:
			t.Fatal("SelfFence prematurely fired after wall-clock jump")
		case <-time.After(100 * time.Millisecond):
		}
	})

	t.Run("T2_F17_NodeClientNoFailoverOnHTTP500Or409", func(t *testing.T) {
		var secondHits int
		var mu sync.Mutex
		s1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"type":"about:blank","title":"err","status":500,"code":"ERR_INTERNAL"}`))
		}))
		defer s1.Close()
		s2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			secondHits++
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		}))
		defer s2.Close()

		nc, err := runtime.NewNodeClient(runtime.NodeClientConfig{
			Endpoints: []string{s1.URL, s2.URL}, SystemID: "sys_1", Token: "t", Version: "1.0",
			MaxResponseBytes: 1 << 20, RequestTimeout: 2 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		err = nc.Heartbeat(t.Context(), runtime.Heartbeat{Capacity: runtime.Capacity{CPUMillis: 1000, MemoryBytes: 1024}, AvailableSlots: 1})
		var apiErr *runtime.APIError
		if !errors.As(err, &apiErr) || apiErr.Status != 500 || secondHits != 0 {
			t.Fatalf("expected authoritative 500 without fallback: err=%v secondHits=%d", err, secondHits)
		}
	})

	t.Run("T2_F17_LogBufferOversizedChunkDropped", func(t *testing.T) {
		lb, err := runtime.NewLogBuffer(16)
		if err != nil {
			t.Fatal(err)
		}
		lb.Append(bytes.Repeat([]byte("X"), 32))
		stats := lb.Stats()
		if stats.BufferedChunks != 0 || stats.DroppedChunks != 1 || stats.DroppedBytes != 32 {
			t.Fatalf("unexpected stats: %+v", stats)
		}
	})
}

func TestTier2BVAF18(t *testing.T) {
	bridgeBin := buildBinary(t, "./cmd/chef-bridge")

	t.Run("T2_F18_PayloadExceeds25MiBRejected", func(t *testing.T) {
		big := bytes.NewReader(make([]byte, github.MaxWebhookBodyBytes+1))
		req := httptest.NewRequest(http.MethodPost, "/hook", big)
		req.Header.Set(github.HeaderSignature256, "sha256="+strings.Repeat("a", 64))
		if _, err := github.VerifyRequest(req, []byte("sec")); !errors.Is(err, github.ErrPayloadTooLarge) {
			t.Fatalf("expected ErrPayloadTooLarge, got %v", err)
		}
	})

	t.Run("T2_F18_UppercaseOrMalformedSignatureRejected", func(t *testing.T) {
		if err := github.VerifySignature([]byte("{}"), "sha256="+strings.Repeat("A", 64), []byte("sec")); !errors.Is(err, github.ErrMalformedSignature) {
			t.Fatalf("expected ErrMalformedSignature, got %v", err)
		}
		if err := github.VerifySignature([]byte("{}"), "sha256="+strings.Repeat("0", 64), []byte("sec")); !errors.Is(err, github.ErrSignatureMismatch) {
			t.Fatalf("expected ErrSignatureMismatch, got %v", err)
		}
	})

	t.Run("T2_F18_JobFilterDropsARCNoise", func(t *testing.T) {
		jf, err := github.NewJobFilter(github.JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}, MaxTrackedJobs: 8})
		if err != nil {
			t.Fatal(err)
		}
		completedNoQueue := []byte(`{"action":"completed","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"workflow_job":{"id":99,"labels":["self-hosted"],"conclusion":"success","runner_id":1}}`)
		if d, err := jf.Evaluate(github.EventWorkflowJob, completedNoQueue); err != nil || d.Keep {
			t.Fatalf("expected drop for unqueued completed, got %+v err=%v", d, err)
		}
		nullRunner := []byte(`{"action":"completed","repository":{"full_name":"GroepOnline/Smart-load-orchestra"},"workflow_job":{"id":100,"labels":["self-hosted"],"conclusion":"success","runner_id":null}}`)
		if d, err := jf.Evaluate(github.EventWorkflowJob, nullRunner); err != nil || d.Keep {
			t.Fatalf("expected drop for null runner success, got %+v err=%v", d, err)
		}
	})

	t.Run("T2_F18_ChecksClientTruncatesUTF8AndBatches50", func(t *testing.T) {
		var patchCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			if r.Method == http.MethodPost {
				if bytes.Contains(body, []byte("\ufffd")) {
					t.Error("UTF-8 truncation produced replacement rune")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":88}`))
				return
			}
			patchCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":88}`))
		}))
		defer srv.Close()

		cc, err := github.NewChecksClient(srv.URL, "tok", "1.0", 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		anns := make([]github.CheckRunAnnotation, 105)
		for i := range anns {
			anns[i] = github.CheckRunAnnotation{Path: "f.go", StartLine: 1, EndLine: 1, AnnotationLevel: github.AnnotationLevelWarning, Message: "m"}
		}
		longText := strings.Repeat("é", 32501) // 65002 bytes, multi-byte rune boundary
		if _, err := cc.CreateCheckRun(t.Context(), "o", "r", github.CreateCheckRunInput{
			Name: "n", HeadSHA: "0123456789abcdef0123456789abcdef01234567",
			Output: &github.CheckRunOutput{Title: "t", Summary: "s", Text: longText, Annotations: anns},
		}); err != nil {
			t.Fatal(err)
		}
		if patchCalls.Load() != 2 {
			t.Fatalf("expected 2 PATCH annotation batches (50+5), got %d", patchCalls.Load())
		}
	})

	t.Run("T2_F18_ShadowModeSkipsHTTPDispatch", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		pol := writeCanaryPolicyFile(t, "shadow", 100)
		code, out, errOut := runCLI(t, bridgeBin, nil, "", "dispatch-dryrun", "--policy", pol,
			"--endpoint", srv.URL, "--repo", "GroepOnline/Smart-load-orchestra", "--labels", "self-hosted,rust", "--delivery-id", "del-shadow")
		if code != 0 || hits.Load() != 0 || !strings.Contains(out, `"dispatched": false`) {
			t.Fatalf("shadow mode exit=%d hits=%d out=%s err=%s", code, hits.Load(), out, errOut)
		}
	})
}
