package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNodeClientIssueCredentialsAndPresignArtifact(t *testing.T) {
	var uploaded []byte
	var gotAuthOnS3 string
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuthOnS3 = r.Header.Get("Authorization")
		if r.URL.Query().Get("X-Amz-Security-Token") != "sts-token" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.Method {
		case http.MethodPut:
			var err error
			uploaded, err = io.ReadAll(r.Body)
			if err != nil {
				t.Fatal(err)
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			_, _ = w.Write(uploaded)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s3Srv.Close()

	expires := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fence-Token") != "7" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		switch r.URL.Path {
		case "/v1/node/attempts/att_01/credentials":
			_ = json.NewEncoder(w).Encode(Credentials{
				SecretRef: "sec_01",
				Token:     "test_ephemeral_tok",
				ExpiresAt: expires,
			})
		case "/v1/node/attempts/att_01/artifacts/presign":
			var req PresignRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(Presign{
				URL:       s3Srv.URL + "/bucket/untrusted/tenant-a/" + req.ArtifactPath + "?X-Amz-Security-Token=sts-token",
				ExpiresAt: expires,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nodeSrv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01",
		Token:            "node-jwt",
		Version:          "test",
		MaxResponseBytes: 4096,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	creds, err := client.IssueAttemptCredentials(context.Background(), "att_01", 7)
	if err != nil {
		t.Fatalf("IssueAttemptCredentials: %v", err)
	}
	if creds.SecretRef != "sec_01" || creds.Token != "test_ephemeral_tok" {
		t.Fatalf("unexpected creds: %+v", creds)
	}

	if err := client.UploadArtifact(context.Background(), "att_01", 7, "out/build.txt", strings.NewReader("artifact-payload")); err != nil {
		t.Fatalf("UploadArtifact: %v", err)
	}
	if gotAuthOnS3 != "" {
		t.Fatalf("node bearer token leaked to S3 presigned URL: %q", gotAuthOnS3)
	}
	got, err := client.DownloadArtifact(context.Background(), "att_01", 7, "out/build.txt")
	if err != nil {
		t.Fatalf("DownloadArtifact: %v", err)
	}
	if !bytes.Equal(got, []byte("artifact-payload")) {
		t.Fatalf("downloaded=%q, want artifact-payload", string(got))
	}

	// Input validation checks.
	if _, err := client.IssueAttemptCredentials(context.Background(), "att_01", 0); err == nil {
		t.Fatal("expected error for invalid fence token")
	}
	if _, err := client.PresignArtifact(context.Background(), "att_01", 7, PresignRequest{ArtifactPath: "a", Method: "DELETE"}); err == nil {
		t.Fatal("expected error for unsupported method")
	}
}

type fakeCredentialJobPlane struct {
	job       AttemptJob
	creds     Credentials
	credsErr  error
	credCalls int
}

func (f *fakeCredentialJobPlane) GetAttemptJob(context.Context, string) (AttemptJob, error) {
	return f.job, nil
}

func (f *fakeCredentialJobPlane) IssueAttemptCredentials(context.Context, string, int64) (Credentials, error) {
	f.credCalls++
	if f.credsErr != nil {
		return Credentials{}, f.credsErr
	}
	return f.creds, nil
}

func TestJobImpactPreparerFetchesDynamicCredentialsForHTTPS(t *testing.T) {
	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      t.TempDir(),
		RemoteBase:         "https://git.example.invalid",
		MaterializeTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	plane := &fakeCredentialJobPlane{
		credsErr: errors.New("broker denied"),
	}
	prep := &jobImpactPreparer{plane: plane, materializer: mat, envAllow: []string{"PATH"}, probeTimeout: time.Second}
	if _, err := prep.resolveAttemptGitToken(context.Background(), Attempt{ID: "att_01", FenceToken: 3}); err == nil || !strings.Contains(err.Error(), "broker denied") {
		t.Fatalf("expected broker error, got %v", err)
	}
	plane.credsErr = nil
	plane.creds = Credentials{SecretRef: "sec_01", Token: "minted-tok", ExpiresAt: time.Now().Add(time.Minute)}
	tok, err := prep.resolveAttemptGitToken(context.Background(), Attempt{ID: "att_01", FenceToken: 3})
	if err != nil || tok != "minted-tok" || plane.credCalls != 2 {
		t.Fatalf("tok=%q calls=%d err=%v", tok, plane.credCalls, err)
	}
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func TestNodeClientPresignAndFetchUpstreamArtifacts(t *testing.T) {
	var gotAuth string
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		if r.URL.Path == "/missing" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("not found"))
			return
		}
		_, _ = w.Write([]byte("upstream-bytes"))
	}))
	defer s3Srv.Close()

	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fence-Token") != "9" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		if r.URL.Path != "/v1/node/attempts/att_up/artifacts/upstream" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req UpstreamArtifactRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(UpstreamArtifactDownloadsResponse{
			Items: []UpstreamArtifactDownload{{
				ArtifactPath: req.ArtifactPath,
				URL:          s3Srv.URL + "/ok",
				SHA256:       strings.Repeat("a", 64),
				SizeBytes:    14,
			}},
		})
	}))
	defer nodeSrv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01",
		Token:            "node-jwt",
		Version:          "test",
		MaxResponseBytes: 4096,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	items, err := client.PresignUpstreamArtifacts(context.Background(), "att_up", 9, UpstreamArtifactRequest{
		UpstreamJobID: "job_prev",
		ArtifactPath:  "dist/app.bin",
	})
	if err != nil || len(items) != 1 || items[0].ArtifactPath != "dist/app.bin" {
		t.Fatalf("items=%+v err=%v", items, err)
	}

	var buf bytes.Buffer
	n, err := client.FetchPresignedArtifact(context.Background(), items[0].URL, &buf)
	if err != nil || n != 14 || buf.String() != "upstream-bytes" {
		t.Fatalf("n=%d body=%q err=%v", n, buf.String(), err)
	}
	if gotAuth != "" {
		t.Fatalf("node bearer token leaked to upstream presigned GET: %q", gotAuth)
	}

	if _, err := client.FetchPresignedArtifact(context.Background(), s3Srv.URL+"/missing", &buf); err == nil {
		t.Fatal("expected error for HTTP 404 presigned fetch")
	}
	if _, err := client.FetchPresignedArtifact(context.Background(), "://bad-url", &buf); err == nil {
		t.Fatal("expected error for invalid URL")
	}
	if _, err := client.FetchPresignedArtifact(context.Background(), items[0].URL, errWriter{err: errors.New("disk full")}); err == nil {
		t.Fatal("expected error when writer fails")
	}

	if _, err := client.PresignUpstreamArtifacts(context.Background(), "../bad", 9, UpstreamArtifactRequest{UpstreamJobID: "j", ArtifactPath: "a"}); err == nil {
		t.Fatal("expected error for invalid attempt ID")
	}
	if _, err := client.PresignUpstreamArtifacts(context.Background(), "att_up", 0, UpstreamArtifactRequest{UpstreamJobID: "j", ArtifactPath: "a"}); err == nil {
		t.Fatal("expected error for invalid fence token")
	}
	if _, err := client.PresignUpstreamArtifacts(context.Background(), "att_up", 9, UpstreamArtifactRequest{}); err == nil {
		t.Fatal("expected error for missing upstream job/path")
	}
	if _, err := client.PresignUpstreamArtifacts(context.Background(), "att_up", 1, UpstreamArtifactRequest{UpstreamJobID: "j", ArtifactPath: "a"}); err == nil {
		t.Fatal("expected conflict error for wrong fence token")
	}
}

func TestNodeClientIssueAttemptRuntimeSecrets(t *testing.T) {
	expires := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fence-Token") != "5" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		var req CredentialsRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if len(req.SecretRefs) != 1 || req.SecretRefs[0] != "sec_db" || req.Delivery != "file" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(runtimeSecretsResponse{
			RuntimeSecrets: []RuntimeSecret{{
				SecretRef: "sec_db",
				Name:      "DB_PASS",
				Value:     "s3cr3t",
				Delivery:  "file",
				ExpiresAt: expires,
			}},
		})
	}))
	defer nodeSrv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01",
		Token:            "node-jwt",
		Version:          "test",
		MaxResponseBytes: 4096,
		RequestTimeout:   time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_sec", 5, []string{"sec_db"}, " file ")
	if err != nil || len(got) != 1 || got[0].Name != "DB_PASS" {
		t.Fatalf("got=%+v err=%v", got, err)
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "../bad", 5, []string{"sec_db"}, "env"); err == nil {
		t.Fatal("expected error for invalid attempt ID")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_sec", 0, []string{"sec_db"}, "env"); err == nil {
		t.Fatal("expected error for invalid fence token")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_sec", 5, nil, "env"); err == nil {
		t.Fatal("expected error for empty secret refs")
	}
	if _, err := client.IssueAttemptRuntimeSecrets(context.Background(), "att_sec", 1, []string{"sec_db"}, "env"); err == nil {
		t.Fatal("expected HTTP 409 conflict error for wrong fence token")
	}
}
