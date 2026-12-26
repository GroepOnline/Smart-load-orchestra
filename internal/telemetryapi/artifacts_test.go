package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type memArtifacts map[string]map[string]string

func (m memArtifacts) AttemptArtifacts(_ context.Context, poolID, attemptID string) (map[string]string, error) {
	return m[poolID+"/"+attemptID], nil
}

func (m memArtifacts) AttemptArtifact(_ context.Context, poolID, attemptID, artifactPath string) (string, bool, error) {
	v, ok := m[poolID+"/"+attemptID][artifactPath]
	return v, ok, nil
}

type stubDownloadPresigner struct {
	lastReq ArtifactDownloadRequest
	fn      func(ctx context.Context, req ArtifactDownloadRequest) (PresignedArtifactDownload, error)
}

func (s *stubDownloadPresigner) PresignArtifactDownload(ctx context.Context, req ArtifactDownloadRequest) (PresignedArtifactDownload, error) {
	s.lastReq = req
	if s.fn != nil {
		return s.fn(ctx, req)
	}
	return PresignedArtifactDownload{
		URL:       "https://s3.local/bucket/" + req.TrustTier + "/" + req.TenantID + "/" + req.ArtifactPath + "?X-Amz-Signature=ok",
		ExpiresAt: time.Unix(1700000300, 0).UTC(),
	}, nil
}

func seedArtifactEntities(t *testing.T, entities *memEntities, attState domain.AttemptState) {
	t.Helper()
	now := time.Unix(1700000000, 0).UTC()
	env := domain.Envelope{SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}
	sysEnv := env
	sysEnv.ID = "sys_1"
	entities.put(t, domain.KindSystem, domain.System{Envelope: sysEnv, PoolID: "pool_1", Status: domain.SystemOnline})

	jobEnv := env
	jobEnv.ID = "job_1"
	entities.put(t, domain.KindJob, domain.Job{
		Envelope:  jobEnv,
		TenantID:  "tenant-a",
		TrustTier: "trusted",
		State:     domain.JobRunning,
	})

	attEnv := env
	attEnv.ID = "att_1"
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope: attEnv,
		JobID:    "job_1",
		SystemID: "sys_1",
		State:    attState,
	})
}

func encodeArtifactEntry(t *testing.T, path, jobID, tenantID, trustTier string, recordedAt time.Time) string {
	t.Helper()
	raw, err := json.Marshal(redisstore.AttemptArtifactRecord{
		ArtifactPath: path,
		StorageKey:   trustTier + "/" + tenantID + "/" + path,
		JobID:        jobID,
		TenantID:     tenantID,
		TrustTier:    trustTier,
		RecordedAt:   recordedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestListAttemptArtifactsPaginationAndStates(t *testing.T) {
	for _, state := range []domain.AttemptState{domain.AttemptRunning, domain.AttemptSucceeded} {
		t.Run(string(state), func(t *testing.T) {
			entities := newMemEntities()
			seedArtifactEntities(t, entities, state)
			t0 := time.Unix(1700000010, 0).UTC()
			arts := memArtifacts{
				"pool_1/att_1": {
					"reports/junit.xml": encodeArtifactEntry(t, "reports/junit.xml", "job_1", "tenant-a", "trusted", t0),
					"bin/app":           encodeArtifactEntry(t, "bin/app", "job_1", "tenant-a", "trusted", t0.Add(time.Second)),
					"logs/summary.txt":  encodeArtifactEntry(t, "logs/summary.txt", "job_1", "tenant-a", "trusted", t0.Add(2*time.Second)),
				},
			}
			svc, err := NewService(Config{
				PageLimit:                   2,
				MaxFilteredEventScanBatches: 16,
				TicketTTL:                   time.Minute,
				TicketTenant:                "t",
				StreamPollInterval:          time.Second,
				MutationIdempotencyTTL:      time.Minute,
				MaxBodyBytes:                1024,
			}, Dependencies{
				Entities:    entities,
				Logs:        memLogs{},
				Artifacts:   arts,
				Ledger:      memLedger{},
				Tickets:     &memTickets{},
				Idempotency: &memIdem{},
				Clock:       fixedClock{},
			})
			if err != nil {
				t.Fatal(err)
			}

			page1, err := svc.ListAttemptArtifacts(context.Background(), "att_1", nil)
			if err != nil {
				t.Fatalf("page1 err=%v", err)
			}
			if len(page1.Items) != 2 || page1.Items[0].ArtifactPath != "bin/app" || page1.Items[1].ArtifactPath != "logs/summary.txt" {
				t.Fatalf("unexpected page1: %+v", page1.Items)
			}
			if page1.Next == nil || *page1.Next != "logs/summary.txt" {
				t.Fatalf("page1 next=%v, want logs/summary.txt", page1.Next)
			}

			page2, err := svc.ListAttemptArtifacts(context.Background(), "att_1", page1.Next)
			if err != nil {
				t.Fatalf("page2 err=%v", err)
			}
			if len(page2.Items) != 1 || page2.Items[0].ArtifactPath != "reports/junit.xml" || page2.Next != nil {
				t.Fatalf("unexpected page2: items=%+v next=%v", page2.Items, page2.Next)
			}
		})
	}
}

func TestDownloadAttemptArtifactServiceBehavior(t *testing.T) {
	entities := newMemEntities()
	seedArtifactEntities(t, entities, domain.AttemptFailed)
	t0 := time.Unix(1700000010, 0).UTC()
	arts := memArtifacts{
		"pool_1/att_1": {
			"reports/junit.xml": encodeArtifactEntry(t, "reports/junit.xml", "job_1", "tenant-a", "trusted", t0),
			"tampered/file.bin": encodeArtifactEntry(t, "tampered/file.bin", "job_1", "tenant-other", "trusted", t0),
		},
	}
	presigner := &stubDownloadPresigner{}
	cfg := Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "t",
		StreamPollInterval:          time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1024,
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:          entities,
		Logs:              memLogs{},
		Artifacts:         arts,
		Ledger:            memLedger{},
		Tickets:           &memTickets{},
		Idempotency:       &memIdem{},
		ArtifactPresigner: presigner,
		Clock:             fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}

	dl, err := svc.DownloadAttemptArtifact(context.Background(), "att_1", "reports/junit.xml")
	if err != nil {
		t.Fatalf("DownloadAttemptArtifact err=%v", err)
	}
	if dl.ArtifactPath != "reports/junit.xml" || dl.Url == "" || presigner.lastReq.TenantID != "tenant-a" || presigner.lastReq.TrustTier != "trusted" {
		t.Fatalf("unexpected download=%+v req=%+v", dl, presigner.lastReq)
	}

	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_1", "missing.txt"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing artifact err=%v, want ErrNotFound", err)
	}
	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_missing", "reports/junit.xml"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing attempt err=%v, want ErrNotFound", err)
	}
	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_1", "tampered/file.bin"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tenant mismatch err=%v, want ErrNotFound", err)
	}
	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_1", "  "); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("blank path err=%v, want ErrBadRequest", err)
	}

	presigner.fn = func(context.Context, ArtifactDownloadRequest) (PresignedArtifactDownload, error) {
		return PresignedArtifactDownload{}, storage.ErrInvalidPresignInput
	}
	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_1", "reports/junit.xml"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("invalid presign input err=%v, want ErrBadRequest", err)
	}

	// Without ArtifactPresigner configured, must return ErrNotImplemented (501).
	svcNoStorage, err := NewService(cfg, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Artifacts:   arts,
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svcNoStorage.DownloadAttemptArtifact(context.Background(), "att_1", "reports/junit.xml"); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("no presigner err=%v, want ErrNotImplemented", err)
	}
}

func TestRedisReadModelAttemptArtifacts(t *testing.T) {
	key, err := redisstore.PoolAttemptArtifactsKey("pool_1", "att_1")
	if err != nil {
		t.Fatal(err)
	}
	slots := fakeSlots{
		values: map[string]map[string]string{
			key: {"reports/junit.xml": `{"artifact_path":"reports/junit.xml"}`},
		},
	}
	logs, _, err := NewRedisReadModel(slots)
	if err != nil {
		t.Fatal(err)
	}
	reader, ok := logs.(ArtifactReader)
	if !ok {
		t.Fatal("redisReadModel must implement ArtifactReader")
	}
	all, err := reader.AttemptArtifacts(context.Background(), "pool_1", "att_1")
	if err != nil || len(all) != 1 {
		t.Fatalf("AttemptArtifacts=(%v,%v), want 1 entry", all, err)
	}
	raw, found, err := reader.AttemptArtifact(context.Background(), "pool_1", "att_1", "reports/junit.xml")
	if err != nil || !found || raw == "" {
		t.Fatalf("AttemptArtifact found=(%q,%v,%v)", raw, found, err)
	}
	_, found, err = reader.AttemptArtifact(context.Background(), "pool_1", "att_1", "nope")
	if err != nil || found {
		t.Fatalf("AttemptArtifact missing=(%v,%v), want (false,nil)", found, err)
	}
}

func TestHTTPArtifactEndpointsAuthAndStatuses(t *testing.T) {
	entities := newMemEntities()
	seedArtifactEntities(t, entities, domain.AttemptSucceeded)
	t0 := time.Unix(1700000010, 0).UTC()
	arts := memArtifacts{
		"pool_1/att_1": {
			"reports/junit.xml": encodeArtifactEntry(t, "reports/junit.xml", "job_1", "tenant-a", "trusted", t0),
		},
	}
	cfg := Config{
		PageLimit:                   10,
		MaxFilteredEventScanBatches: 16,
		TicketTTL:                   time.Minute,
		TicketTenant:                "t",
		StreamPollInterval:          time.Second,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1024,
	}
	svc, err := NewService(cfg, Dependencies{
		Entities:          entities,
		Logs:              memLogs{},
		Artifacts:         arts,
		Ledger:            memLedger{},
		Tickets:           &memTickets{},
		Idempotency:       &memIdem{},
		ArtifactPresigner: &stubDownloadPresigner{},
		Clock:             fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
		switch token {
		case "read-ok":
			return &auth.Principal{Subject: "op", Scopes: []string{"control:read"}, Method: auth.MethodIntrospection}, nil
		case "no-scope":
			return &auth.Principal{Subject: "op", Scopes: []string{"other:scope"}, Method: auth.MethodIntrospection}, nil
		default:
			return nil, errors.New("bad token")
		}
	})
	h, err := NewHandler(svc, authenticator, telemetry.Config{}, controlhttp.ScopePolicy{
		Read:    []string{"control:read"},
		Write:   []string{"control:write"},
		Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}

	doReq := func(path, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := doReq("/v1/telemetry/attempts/att_1/artifacts", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated list status=%d, want 401", rec.Code)
	}
	if rec := doReq("/v1/telemetry/attempts/att_1/artifacts", "no-scope"); rec.Code != http.StatusForbidden {
		t.Fatalf("forbidden list status=%d, want 403", rec.Code)
	}
	if rec := doReq("/v1/telemetry/attempts/att_1/artifacts/download?path=reports/junit.xml", "no-scope"); rec.Code != http.StatusForbidden {
		t.Fatalf("forbidden download status=%d, want 403", rec.Code)
	}

	rec := doReq("/v1/telemetry/attempts/att_1/artifacts", "read-ok")
	if rec.Code != http.StatusOK {
		t.Fatalf("list status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listResp telemetryhttp.ListAttemptArtifacts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil || len(listResp.Items) != 1 {
		t.Fatalf("decode list=%+v err=%v", listResp, err)
	}

	rec = doReq("/v1/telemetry/attempts/att_1/artifacts/download?path=reports/junit.xml", "read-ok")
	if rec.Code != http.StatusOK {
		t.Fatalf("download status=%d body=%s", rec.Code, rec.Body.String())
	}
	var dlResp telemetryhttp.ArtifactDownload
	if err := json.Unmarshal(rec.Body.Bytes(), &dlResp); err != nil || dlResp.Url == "" {
		t.Fatalf("decode download=%+v err=%v", dlResp, err)
	}

	if rec := doReq("/v1/telemetry/attempts/att_1/artifacts/download", "read-ok"); rec.Code != http.StatusBadRequest {
		t.Fatalf("missing path query status=%d, want 400", rec.Code)
	}
	if rec := doReq("/v1/telemetry/attempts/att_1/artifacts/download?path=unknown", "read-ok"); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown path status=%d, want 404", rec.Code)
	}

	// 501 when storage is not configured.
	svcNoStorage, err := NewService(cfg, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Artifacts:   arts,
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	hNoStorage := authedHandler(t, svcNoStorage)
	if rec := get(t, hNoStorage, "/v1/telemetry/attempts/att_1/artifacts/download?path=reports/junit.xml"); rec.Code != http.StatusNotImplemented {
		t.Fatalf("no storage status=%d, want 501", rec.Code)
	}
}
