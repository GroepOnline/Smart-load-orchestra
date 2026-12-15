package runtime

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNodeClientIssueAttemptCredentialsAndPresignArtifact(t *testing.T) {
	exp := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer node-jwt" {
			http.Error(w, "unauth", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Idempotency-Key") == "" || r.Header.Get("X-Fence-Token") != "7" {
			http.Error(w, "missing headers", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/v1/node/attempts/att_01/credentials":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(AttemptCredentials{
				SecretRef: "sec_01",
				ExpiresAt: exp,
				Token:     "ephemeral-secret-token",
				TokenType: "git_token",
			})
		case "/v1/node/attempts/att_01/artifacts/presign":
			var req PresignRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "bad body", http.StatusBadRequest)
				return
			}
			if req.ArtifactPath != "dist/app.tar.gz" || req.Method != http.MethodPut {
				http.Error(w, "unexpected presign request", http.StatusUnprocessableEntity)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(PresignedArtifact{
				URL:       "https://s3.example.test/bucket/trusted/t1/job_1/att_01/dist/app.tar.gz?X-Amz-Signature=abc",
				ExpiresAt: exp,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01",
		Token:            "node-jwt",
		Version:          "1.0.0",
		MaxResponseBytes: 1 << 20,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	creds, err := client.IssueAttemptCredentials(context.Background(), "att_01", 7)
	if err != nil {
		t.Fatalf("IssueAttemptCredentials: %v", err)
	}
	if creds.SecretRef != "sec_01" || creds.Token != "ephemeral-secret-token" || creds.TokenType != "git_token" || !creds.ExpiresAt.Equal(exp) {
		t.Fatalf("unexpected credentials: %v", creds)
	}
	// Verify String() and GoString() redact Token.
	if strings.Contains(fmt.Sprint(creds), "ephemeral-secret-token") || strings.Contains(fmt.Sprintf("%#v", creds), "ephemeral-secret-token") {
		t.Fatal("AttemptCredentials leaked token in String/GoString")
	}

	presigned, err := client.PresignArtifact(context.Background(), "att_01", 7, "dist/app.tar.gz", http.MethodPut)
	if err != nil {
		t.Fatalf("PresignArtifact: %v", err)
	}
	if !strings.Contains(presigned.URL, "X-Amz-Signature=abc") || !presigned.ExpiresAt.Equal(exp) {
		t.Fatalf("unexpected presign: %+v", presigned)
	}

	// Local validation errors
	if _, err := client.IssueAttemptCredentials(context.Background(), "../bad", 7); err == nil {
		t.Fatal("expected error for invalid attempt id")
	}
	if _, err := client.IssueAttemptCredentials(context.Background(), "att_01", 0); err == nil {
		t.Fatal("expected error for fence 0")
	}
	if _, err := client.PresignArtifact(context.Background(), "../bad", 7, "a", http.MethodGet); err == nil {
		t.Fatal("expected error for invalid attempt id")
	}
	if _, err := client.PresignArtifact(context.Background(), "att_01", 0, "a", http.MethodGet); err == nil {
		t.Fatal("expected error for fence 0")
	}
	if _, err := client.PresignArtifact(context.Background(), "att_01", 7, "", http.MethodGet); err == nil {
		t.Fatal("expected error for empty artifact path")
	}
	if _, err := client.PresignArtifact(context.Background(), "att_01", 7, "a", http.MethodDelete); err == nil {
		t.Fatal("expected error for invalid method")
	}
}

func TestNodeClientRejectsIncompleteCredentialAndPresignResponses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{srv.URL},
		SystemID:         "sys_01",
		Token:            "node-jwt",
		Version:          "1.0.0",
		MaxResponseBytes: 1 << 20,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.IssueAttemptCredentials(context.Background(), "att_01", 1); err == nil {
		t.Fatal("expected error for incomplete credentials response")
	}
	if _, err := client.PresignArtifact(context.Background(), "att_01", 1, "a.bin", http.MethodGet); err == nil {
		t.Fatal("expected error for incomplete presign response")
	}
}

func TestMaterializeWithTokenValidationAndRedaction(t *testing.T) {
	root := t.TempDir()
	localMat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(root, "ws"),
		RemoteBase:         filepath.Join(root, "remotes"),
		MaterializeTimeout: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if localMat.HasStaticToken() || localMat.IsHTTPS() {
		t.Fatalf("unexpected flags: static=%v https=%v", localMat.HasStaticToken(), localMat.IsHTTPS())
	}
	impact := validPrepareImpact(strings.Repeat("a", 40), strings.Repeat("b", 40), "true")
	if _, err := localMat.MaterializeWithToken(context.Background(), "att_1", impact, "tok with space"); err == nil {
		t.Fatal("expected error for token with whitespace")
	}
	if _, err := localMat.MaterializeWithToken(context.Background(), "att_1", impact, "secret-token"); err == nil {
		t.Fatal("expected error for token with non-HTTPS remote")
	}

	rawToken := "super-secret-git-tok"
	basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + rawToken))
	redacted := redactGitTokenErr(errors.New("failed with "+rawToken+" and "+basic), rawToken)
	if strings.Contains(redacted.Error(), rawToken) || strings.Contains(redacted.Error(), basic) {
		t.Fatalf("redactGitTokenErr leaked secret: %v", redacted)
	}
}

type fakeCredentialJobPlane struct {
	fakeAttemptJobPlane
	creds     AttemptCredentials
	credErr   error
	credCalls int
	lastFence int64
}

func (f *fakeCredentialJobPlane) IssueAttemptCredentials(_ context.Context, _ string, fenceToken int64) (AttemptCredentials, error) {
	f.credCalls++
	f.lastFence = fenceToken
	if f.credErr != nil {
		return AttemptCredentials{}, f.credErr
	}
	return f.creds, nil
}

func startTestPrivateGitHTTPS(t *testing.T, projectRoot, wantToken string) (string, string) {
	t.Helper()
	execPathOut, err := exec.Command("git", "--exec-path").Output()
	if err != nil {
		t.Skipf("git --exec-path unavailable: %v", err)
	}
	backend := filepath.Join(strings.TrimSpace(string(execPathOut)), "git-http-backend")
	if info, err := os.Stat(backend); err != nil || info.IsDir() {
		t.Skipf("git-http-backend unavailable: %v", err)
	}
	wantBasic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + wantToken))
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme, encoded, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "basic") || encoded != wantBasic {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		cgiHandler := &cgi.Handler{
			Path: backend,
			Root: "/",
			Env: []string{
				"GIT_PROJECT_ROOT=" + projectRoot,
				"GIT_HTTP_EXPORT_ALL=1",
			},
		}
		cgiHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	cert := srv.Certificate()
	pemData := encodePEMCert(cert.Raw)
	if err := os.WriteFile(caFile, pemData, 0o600); err != nil {
		t.Fatal(err)
	}
	return srv.URL, caFile
}

func encodePEMCert(der []byte) []byte {
	const lineLen = 64
	b64 := base64.StdEncoding.EncodeToString(der)
	var b strings.Builder
	b.WriteString("-----BEGIN CERTIFICATE-----\n")
	for i := 0; i < len(b64); i += lineLen {
		end := min(i+lineLen, len(b64))
		b.WriteString(b64[i:end])
		b.WriteByte('\n')
	}
	b.WriteString("-----END CERTIFICATE-----\n")
	return []byte(b.String())
}

func TestJobImpactPrepareFetchesAttemptCredentialsForPrivateHTTPSRepo(t *testing.T) {
	remoteRoot, sha, tree := createExactGitRemote(t)
	token := "ephemeral_git_token_12345"
	httpsBase, caFile := startTestPrivateGitHTTPS(t, strings.TrimPrefix(remoteRoot, "file://"), token)

	impact := validPrepareImpact(sha, tree, "cat checked.txt")
	job := AttemptJob{JobID: "job_priv", Impact: impact}
	plane := &fakeCredentialJobPlane{
		fakeAttemptJobPlane: fakeAttemptJobPlane{job: job},
		creds: AttemptCredentials{
			SecretRef: "sec_01",
			ExpiresAt: time.Now().UTC().Add(time.Minute),
			Token:     token,
			TokenType: "git_token",
		},
	}

	workspaceRoot := filepath.Join(t.TempDir(), "workspaces")
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      workspaceRoot,
		RemoteBase:         httpsBase,
		GitCAFile:          caFile,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommand(plane, materializer, []string{"PATH"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	prepared, err := prepare(context.Background(), Attempt{ID: "att_priv", JobID: "job_priv", FenceToken: 4})
	if err != nil {
		t.Fatalf("prepare private HTTPS repo without static token: %v", err)
	}
	defer func() { _ = prepared.Cleanup() }()

	if plane.credCalls != 1 || plane.lastFence != 4 {
		t.Fatalf("credCalls=%d lastFence=%d, want 1 and 4", plane.credCalls, plane.lastFence)
	}
	if _, err := os.Stat(filepath.Join(prepared.Dir, "checked.txt")); err != nil {
		t.Fatalf("checked out file missing: %v", err)
	}
	// Ensure token was never written into .git/config.
	gitConfig, err := os.ReadFile(filepath.Join(prepared.Dir, ".git", "config"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(gitConfig), token) {
		t.Fatal("git token leaked into .git/config")
	}
}
