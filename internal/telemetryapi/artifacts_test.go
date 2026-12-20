package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

type stubArtifactStore struct {
	listFn    func(ctx context.Context, scope storage.Scope, tenant, attemptID, cursor string, maxKeys int32) (storage.AttemptObjectPage, error)
	presignFn func(ctx context.Context, scope storage.Scope, tenant, attemptID, artifactPath, method string) (storage.PresignedURL, error)
}

func (s stubArtifactStore) ListAttemptObjects(ctx context.Context, scope storage.Scope, tenant, attemptID, cursor string, maxKeys int32) (storage.AttemptObjectPage, error) {
	return s.listFn(ctx, scope, tenant, attemptID, cursor, maxKeys)
}

func (s stubArtifactStore) Presign(ctx context.Context, scope storage.Scope, tenant, attemptID, artifactPath, method string) (storage.PresignedURL, error) {
	return s.presignFn(ctx, scope, tenant, attemptID, artifactPath, method)
}

func seedAttemptAndJob(t *testing.T, entities *memEntities, attID, jobID, tenantID, trustTier string, state domain.AttemptState) {
	t.Helper()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	entities.put(t, domain.KindJob, domain.Job{
		Envelope:  domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:  tenantID,
		TrustTier: trustTier,
	})
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope: domain.Envelope{ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:    jobID,
		SystemID: "sys_1",
		State:    state,
	})
}

func TestAttemptArtifactsEndpointsAndAuth(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 30, 0, 0, time.UTC)
	svc, entities := env(t)
	seedAttemptAndJob(t, entities, "att_finished", "job_1", "tenant-a", "untrusted", domain.AttemptSucceeded)
	seedAttemptAndJob(t, entities, "att_running", "job_2", "tenant-b", "trusted", domain.AttemptRunning)

	var seenMethod string
	var seenScope storage.Scope
	var seenTenant string
	var seenAttempt string
	var seenMaxKeys int32

	svc.deps.Artifacts = stubArtifactStore{
		listFn: func(_ context.Context, scope storage.Scope, tenant, attemptID, cursor string, maxKeys int32) (storage.AttemptObjectPage, error) {
			seenScope, seenTenant, seenAttempt, seenMaxKeys = scope, tenant, attemptID, maxKeys
			if cursor == "c2" {
				return storage.AttemptObjectPage{
					Items: []storage.AttemptObject{{
						Path:         "reports/junit.xml",
						SizeBytes:    256,
						ETag:         "etag2",
						LastModified: now,
					}},
				}, nil
			}
			return storage.AttemptObjectPage{
				Items: []storage.AttemptObject{{
					Path:         "dist/app.tar.gz",
					SizeBytes:    4096,
					ETag:         "etag1",
					LastModified: now.Add(-time.Minute),
				}},
				NextCursor: "c2",
			}, nil
		},
		presignFn: func(_ context.Context, scope storage.Scope, tenant, attemptID, artifactPath, method string) (storage.PresignedURL, error) {
			seenScope, seenTenant, seenAttempt, seenMethod = scope, tenant, attemptID, method
			if strings.Contains(artifactPath, "..") {
				return storage.PresignedURL{}, storage.ErrInvalidPresignInput
			}
			key := string(scope) + "/" + tenant + "/attempts/" + attemptID + "/" + artifactPath
			return storage.PresignedURL{
				URL:       "https://s3.local/bucket/" + key + "?X-Amz-Security-Token=tok",
				Key:       key,
				ExpiresAt: now.Add(5 * time.Minute),
			}, nil
		},
	}

	h := authedHandler(t, svc)

	// 1. List artifacts for finished attempt with limit clamping and cursor pagination.
	rec := get(t, h, "/v1/telemetry/attempts/att_finished/artifacts?limit=1")
	if rec.Code != http.StatusOK {
		t.Fatalf("list finished status=%d body=%s", rec.Code, rec.Body.String())
	}
	var page1 telemetryhttp.ListAttemptArtifacts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page1); err != nil {
		t.Fatalf("decode page1: %v", err)
	}
	if len(page1.Items) != 1 || page1.Items[0].Path != "dist/app.tar.gz" || page1.Items[0].SizeBytes != 4096 || page1.Items[0].Etag != "etag1" {
		t.Fatalf("unexpected page1: %+v", page1)
	}
	if page1.NextCursor == nil || *page1.NextCursor != "c2" {
		t.Fatalf("unexpected next_cursor: %v", page1.NextCursor)
	}
	if seenScope != storage.ScopeUntrusted || seenTenant != "tenant-a" || seenAttempt != "att_finished" || seenMaxKeys != 1 {
		t.Fatalf("unexpected list call args: scope=%q tenant=%q att=%q maxKeys=%d", seenScope, seenTenant, seenAttempt, seenMaxKeys)
	}

	// Second page with cursor.
	rec = get(t, h, "/v1/telemetry/attempts/att_finished/artifacts?cursor=c2")
	if rec.Code != http.StatusOK {
		t.Fatalf("list page2 status=%d body=%s", rec.Code, rec.Body.String())
	}
	var page2 telemetryhttp.ListAttemptArtifacts200JSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &page2); err != nil {
		t.Fatalf("decode page2: %v", err)
	}
	if len(page2.Items) != 1 || page2.Items[0].Path != "reports/junit.xml" || page2.NextCursor != nil {
		t.Fatalf("unexpected page2: %+v", page2)
	}

	// Running attempt listing also works (no live-lease restriction).
	rec = get(t, h, "/v1/telemetry/attempts/att_running/artifacts")
	if rec.Code != http.StatusOK || seenScope != storage.ScopeTrusted || seenTenant != "tenant-b" {
		t.Fatalf("list running status=%d scope=%q tenant=%q", rec.Code, seenScope, seenTenant)
	}

	// 2. Download presigning uses GET only and returns attempt-scoped URL.
	rec = get(t, h, "/v1/telemetry/attempts/att_finished/artifacts/download?path=dist/app.tar.gz")
	if rec.Code != http.StatusOK {
		t.Fatalf("download status=%d body=%s", rec.Code, rec.Body.String())
	}
	var dl telemetryhttp.ArtifactDownload
	if err := json.Unmarshal(rec.Body.Bytes(), &dl); err != nil {
		t.Fatalf("decode download: %v", err)
	}
	if seenMethod != http.MethodGet {
		t.Fatalf("presign method = %q, want GET", seenMethod)
	}
	if dl.Path != "dist/app.tar.gz" || !strings.Contains(dl.Url, "/untrusted/tenant-a/attempts/att_finished/dist/app.tar.gz") {
		t.Fatalf("unexpected download response: %+v", dl)
	}

	// 3. Traversal path and invalid inputs return HTTP 400.
	for _, badPath := range []string{
		"/v1/telemetry/attempts/att_finished/artifacts/download?path=../secret.txt",
		"/v1/telemetry/attempts/att_finished/artifacts/download?path=",
		"/v1/telemetry/attempts/att_finished/artifacts/download",
		"/v1/telemetry/attempts/att_finished/artifacts?limit=0",
	} {
		rec = get(t, h, badPath)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s status=%d, want 400 (body=%s)", badPath, rec.Code, rec.Body.String())
		}
	}

	// 4. Unknown attempt returns HTTP 404.
	if rec := get(t, h, "/v1/telemetry/attempts/att_missing/artifacts"); rec.Code != http.StatusNotFound {
		t.Fatalf("missing attempt list status=%d, want 404", rec.Code)
	}
	if rec := get(t, h, "/v1/telemetry/attempts/att_missing/artifacts/download?path=a.bin"); rec.Code != http.StatusNotFound {
		t.Fatalf("missing attempt download status=%d, want 404", rec.Code)
	}

	// 5. Auth (401) and scopes.Read (403) enforcement.
	scopeAuth := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*auth.Principal, error) {
		switch token {
		case "write-only":
			return &auth.Principal{Subject: "writer", Scopes: []string{"control:write"}, Method: auth.MethodIntrospection}, nil
		case "read-only":
			return &auth.Principal{Subject: "reader", Scopes: []string{"control:read"}, Method: auth.MethodIntrospection}, nil
		default:
			return nil, errors.New("invalid token")
		}
	})
	scopedHandler, err := NewHandler(svc, scopeAuth, telemetry.Config{}, controlhttp.ScopePolicy{
		Read:    []string{"control:read"},
		Write:   []string{"control:write"},
		Approve: []string{"control:approve"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, endpoint := range []string{
		"/v1/telemetry/attempts/att_finished/artifacts",
		"/v1/telemetry/attempts/att_finished/artifacts/download?path=dist/app.tar.gz",
	} {
		// Unauthenticated -> 401
		req := httptest.NewRequest(http.MethodGet, endpoint, nil)
		rec := httptest.NewRecorder()
		scopedHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated %s status=%d, want 401", endpoint, rec.Code)
		}
		// Missing scopes.Read -> 403
		req = httptest.NewRequest(http.MethodGet, endpoint, nil)
		req.Header.Set("Authorization", "Bearer write-only")
		rec = httptest.NewRecorder()
		scopedHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("write-only %s status=%d, want 403", endpoint, rec.Code)
		}
		// With scopes.Read -> 200
		req = httptest.NewRequest(http.MethodGet, endpoint, nil)
		req.Header.Set("Authorization", "Bearer read-only")
		rec = httptest.NewRecorder()
		scopedHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("read-only %s status=%d, want 200", endpoint, rec.Code)
		}
	}
}

func TestAttemptArtifactsUnconfiguredReturns501(t *testing.T) {
	svc, entities := env(t)
	seedAttemptAndJob(t, entities, "att_1", "job_1", "tenant-a", "untrusted", domain.AttemptSucceeded)
	svc.deps.Artifacts = nil
	h := authedHandler(t, svc)

	for _, endpoint := range []string{
		"/v1/telemetry/attempts/att_1/artifacts",
		"/v1/telemetry/attempts/att_1/artifacts/download?path=dist/app.tar.gz",
	} {
		rec := get(t, h, endpoint)
		if rec.Code != http.StatusNotImplemented {
			t.Fatalf("%s status=%d, want 501 (body=%s)", endpoint, rec.Code, rec.Body.String())
		}
	}
}

func TestAttemptArtifactsJobLoadErrorClassification(t *testing.T) {
	svc, entities := env(t)
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	entities.put(t, domain.KindAttempt, domain.Attempt{
		Envelope: domain.Envelope{ID: "att_orphan", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:    "job_missing",
		SystemID: "sys_1",
		State:    domain.AttemptSucceeded,
	})
	seedAttemptAndJob(t, entities, "att_outage", "job_outage", "tenant-a", "untrusted", domain.AttemptSucceeded)
	svc.deps.Artifacts = stubArtifactStore{
		listFn: func(context.Context, storage.Scope, string, string, string, int32) (storage.AttemptObjectPage, error) {
			t.Fatal("ListAttemptObjects should not be called when job load fails")
			return storage.AttemptObjectPage{}, nil
		},
		presignFn: func(context.Context, storage.Scope, string, string, string, string) (storage.PresignedURL, error) {
			t.Fatal("Presign should not be called when job load fails")
			return storage.PresignedURL{}, nil
		},
	}
	h := authedHandler(t, svc)

	// Genuinely missing parent job returns 404.
	for _, endpoint := range []string{
		"/v1/telemetry/attempts/att_orphan/artifacts",
		"/v1/telemetry/attempts/att_orphan/artifacts/download?path=dist/app.tar.gz",
	} {
		rec := get(t, h, endpoint)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("missing job %s status=%d, want 404 (body=%s)", endpoint, rec.Code, rec.Body.String())
		}
	}

	// Transient store outage while loading parent job must return 500, not 404.
	errStoreOutage := errors.New("valkey dial timeout")
	entities.loadErr = func(kind domain.EntityKind, id string) error {
		if kind == domain.KindJob && id == "job_outage" {
			return errStoreOutage
		}
		return nil
	}
	if _, err := svc.ListAttemptArtifacts(context.Background(), "att_outage", nil, nil); err == nil || errors.Is(err, ErrNotFound) || !errors.Is(err, errStoreOutage) {
		t.Fatalf("ListAttemptArtifacts outage err = %v, want wrapped errStoreOutage (not ErrNotFound)", err)
	}
	if _, err := svc.DownloadAttemptArtifact(context.Background(), "att_outage", "dist/app.tar.gz"); err == nil || errors.Is(err, ErrNotFound) || !errors.Is(err, errStoreOutage) {
		t.Fatalf("DownloadAttemptArtifact outage err = %v, want wrapped errStoreOutage (not ErrNotFound)", err)
	}
	for _, endpoint := range []string{
		"/v1/telemetry/attempts/att_outage/artifacts",
		"/v1/telemetry/attempts/att_outage/artifacts/download?path=dist/app.tar.gz",
	} {
		rec := get(t, h, endpoint)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("job load outage %s status=%d, want 500 (body=%s)", endpoint, rec.Code, rec.Body.String())
		}
	}
}
