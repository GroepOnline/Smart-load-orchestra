package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

type staticClock struct{ now time.Time }

func (c staticClock) Now() time.Time { return c.now }

func TestNodeClientPresignAndCredentials(t *testing.T) {
	var seenPresignFence, seenPresignIdem, seenCredsFence, seenCredsIdem string
	var seenPresignBody PresignRequest
	exp := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/node/attempts/att_1/artifacts/presign":
			seenPresignFence = r.Header.Get("X-Fence-Token")
			seenPresignIdem = r.Header.Get("Idempotency-Key")
			_ = json.NewDecoder(r.Body).Decode(&seenPresignBody)
			_ = json.NewEncoder(w).Encode(Presign{
				URL:       "https://s3.local.test/bucket/trusted/ten_1/job_1/att_1/out.bin?X-Amz-Signature=abc",
				ExpiresAt: exp,
			})
		case "/v1/node/attempts/att_1/credentials":
			seenCredsFence = r.Header.Get("X-Fence-Token")
			seenCredsIdem = r.Header.Get("Idempotency-Key")
			_ = json.NewEncoder(w).Encode(AttemptCredentials{
				SecretRef: "sec_01J00000000000000000000001",
				ExpiresAt: exp,
			})
		case "/v1/node/attempts/att_empty/artifacts/presign":
			_, _ = w.Write([]byte(`{}`))
		case "/v1/node/attempts/att_empty/credentials":
			_, _ = w.Write([]byte(`{}`))
		case "/v1/node/attempts/att_denied/credentials":
			w.Header().Set("Content-Type", "application/problem+json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(Problem{Title: "Forbidden", Status: 403, Code: "ERR_SUBJECT_MISMATCH"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_1",
		Token:            "node-jwt",
		Version:          "1.0.0",
		MaxResponseBytes: 65536,
		RequestTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	presign, err := client.PresignArtifact(t.Context(), "att_1", 7, PresignRequest{
		ArtifactPath: "out.bin",
		Method:       http.MethodPut,
	})
	if err != nil {
		t.Fatalf("PresignArtifact: %v", err)
	}
	if seenPresignFence != "7" || seenPresignIdem == "" || seenPresignBody.ArtifactPath != "out.bin" || seenPresignBody.Method != "PUT" {
		t.Fatalf("unexpected presign request: fence=%q idem=%q body=%+v", seenPresignFence, seenPresignIdem, seenPresignBody)
	}
	if !strings.Contains(presign.URL, "/out.bin") || !presign.ExpiresAt.Equal(exp) {
		t.Fatalf("unexpected presign response: %+v", presign)
	}

	creds, err := client.IssueAttemptCredentials(t.Context(), "att_1", 7)
	if err != nil {
		t.Fatalf("IssueAttemptCredentials: %v", err)
	}
	if seenCredsFence != "7" || seenCredsIdem == "" {
		t.Fatalf("unexpected credentials headers: fence=%q idem=%q", seenCredsFence, seenCredsIdem)
	}
	if creds.SecretRef != "sec_01J00000000000000000000001" || !creds.ExpiresAt.Equal(exp) {
		t.Fatalf("unexpected credentials response: %+v", creds)
	}

	// Client-side validation errors.
	if _, err := client.PresignArtifact(t.Context(), "../bad", 1, PresignRequest{ArtifactPath: "a", Method: "GET"}); err == nil {
		t.Fatal("expected error for invalid attempt id")
	}
	if _, err := client.PresignArtifact(t.Context(), "att_1", 0, PresignRequest{ArtifactPath: "a", Method: "GET"}); err == nil {
		t.Fatal("expected error for zero fence token")
	}
	if _, err := client.PresignArtifact(t.Context(), "att_1", 1, PresignRequest{ArtifactPath: "", Method: "GET"}); err == nil {
		t.Fatal("expected error for empty artifact path")
	}
	if _, err := client.PresignArtifact(t.Context(), "att_1", 1, PresignRequest{ArtifactPath: "a", Method: "DELETE"}); err == nil {
		t.Fatal("expected error for invalid method")
	}
	if _, err := client.PresignArtifact(t.Context(), "att_empty", 1, PresignRequest{ArtifactPath: "a", Method: "GET"}); err == nil {
		t.Fatal("expected error for empty presign response")
	}
	if _, err := client.IssueAttemptCredentials(t.Context(), "../bad", 1); err == nil {
		t.Fatal("expected error for invalid attempt id")
	}
	if _, err := client.IssueAttemptCredentials(t.Context(), "att_1", 0); err == nil {
		t.Fatal("expected error for zero fence token")
	}
	if _, err := client.IssueAttemptCredentials(t.Context(), "att_empty", 1); err == nil {
		t.Fatal("expected error for empty credentials response")
	}
	var apiErr *APIError
	if _, err := client.IssueAttemptCredentials(t.Context(), "att_denied", 1); !errors.As(err, &apiErr) || apiErr.Status != 403 {
		t.Fatalf("denied err = %v, want 403 APIError", err)
	}
}

type fakeCredsPlane struct {
	creds AttemptCredentials
	err   error
}

func (f fakeCredsPlane) IssueAttemptCredentials(context.Context, string, int64) (AttemptCredentials, error) {
	return f.creds, f.err
}

func TestAttemptSecretResolverWithConfinedFileBackend(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	dir := t.TempDir()
	secID := "sec_01J00000000000000000000001"
	if err := os.WriteFile(filepath.Join(dir, secID), []byte("tok-from-confined-dir\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "empty_ref"), []byte("   \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	backend, err := auth.NewFileBackend(dir, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := backend.(interface{ Close() error }); ok {
		t.Cleanup(func() { _ = closer.Close() })
	}

	if _, err := NewAttemptSecretResolver(nil, backend, staticClock{now: now}); err == nil {
		t.Fatal("expected error for nil plane")
	}
	if _, err := NewAttemptSecretResolver(fakeCredsPlane{}, nil, staticClock{now: now}); err == nil {
		t.Fatal("expected error for nil backend")
	}
	if _, err := NewAttemptSecretResolver(fakeCredsPlane{}, backend, nil); err == nil {
		t.Fatal("expected error for nil clock")
	}

	res, err := NewAttemptSecretResolver(fakeCredsPlane{
		creds: AttemptCredentials{SecretRef: secID, ExpiresAt: now.Add(time.Minute)},
	}, backend, staticClock{now: now})
	if err != nil {
		t.Fatal(err)
	}
	tok, err := res.ResolveAttemptToken(t.Context(), Attempt{ID: "att_1", FenceToken: 2})
	if err != nil {
		t.Fatalf("ResolveAttemptToken: %v", err)
	}
	if tok != "tok-from-confined-dir" {
		t.Fatalf("token = %q, want tok-from-confined-dir", tok)
	}

	// Expired lease rejected.
	expiredRes, _ := NewAttemptSecretResolver(fakeCredsPlane{
		creds: AttemptCredentials{SecretRef: secID, ExpiresAt: now.Add(-time.Second)},
	}, backend, staticClock{now: now})
	if _, err := expiredRes.ResolveAttemptToken(t.Context(), Attempt{ID: "att_1", FenceToken: 2}); err == nil {
		t.Fatal("expected error for expired credentials lease")
	}

	// Empty local secret rejected.
	emptyRes, _ := NewAttemptSecretResolver(fakeCredsPlane{
		creds: AttemptCredentials{SecretRef: "empty_ref", ExpiresAt: now.Add(time.Minute)},
	}, backend, staticClock{now: now})
	if _, err := emptyRes.ResolveAttemptToken(t.Context(), Attempt{ID: "att_1", FenceToken: 2}); err == nil {
		t.Fatal("expected error for empty local secret")
	}

	// Missing local secret rejected.
	missingRes, _ := NewAttemptSecretResolver(fakeCredsPlane{
		creds: AttemptCredentials{SecretRef: "sec_missing", ExpiresAt: now.Add(time.Minute)},
	}, backend, staticClock{now: now})
	if _, err := missingRes.ResolveAttemptToken(t.Context(), Attempt{ID: "att_1", FenceToken: 2}); err == nil {
		t.Fatal("expected error for missing local secret")
	}

	// Plane error propagated.
	errRes, _ := NewAttemptSecretResolver(fakeCredsPlane{err: errors.New("plane down")}, backend, staticClock{now: now})
	if _, err := errRes.ResolveAttemptToken(t.Context(), Attempt{ID: "att_1", FenceToken: 2}); err == nil {
		t.Fatal("expected error for plane failure")
	}
}
