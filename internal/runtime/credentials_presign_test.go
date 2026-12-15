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
