package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubArtifactDownloader struct {
	downloads map[string][]UpstreamArtifactDownload
	bodies    map[string]string
}

func (s *stubArtifactDownloader) PresignUpstreamArtifacts(_ context.Context, _ string, _ int64, req UpstreamArtifactRequest) ([]UpstreamArtifactDownload, error) {
	return s.downloads[req.UpstreamJobID+"|"+req.ArtifactPath], nil
}

func (s *stubArtifactDownloader) FetchPresignedArtifact(_ context.Context, rawURL string, dst io.Writer) (int64, error) {
	n, err := io.WriteString(dst, s.bodies[rawURL])
	return int64(n), err
}

func TestStageUpstreamArtifactsVerifySHA256AndPolicy(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	upJobID := "job_01J00000000000000000000001"
	upAttID := "att_01J00000000000000000000001"
	payload := "compiled-binary-bytes"
	sum := sha256.Sum256([]byte(payload))
	validSHA := hex.EncodeToString(sum[:])

	dl := &stubArtifactDownloader{
		downloads: map[string][]UpstreamArtifactDownload{
			upJobID + "|dist/app.bin": {{
				UpstreamJobID:     upJobID,
				UpstreamAttemptID: upAttID,
				ArtifactPath:      "dist/app.bin",
				URL:               "https://s3.local/app.bin",
				ExpiresAt:         time.Now().Add(time.Minute),
				SHA256:            validSHA,
				SizeBytes:         int64(len(payload)),
			}},
		},
		bodies: map[string]string{
			"https://s3.local/app.bin": payload,
		},
	}

	prep := &jobImpactPreparer{artifactDownloader: dl}
	att := Attempt{ID: "att_01J00000000000000000000002", JobID: "job_01J00000000000000000000002", FenceToken: 1}
	job := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID: upJobID,
			ArtifactInputs: []domain.ArtifactInput{{
				Path:     "dist/app.bin",
				Dest:     "staged/app.bin",
				Required: true,
			}},
		}},
		Impact: domain.JobImpact{ArtifactFailurePolicy: domain.ArtifactFailurePolicyFail},
	}

	staged, err := prep.stageUpstreamArtifacts(ctx, att, job, ws)
	if err != nil {
		t.Fatalf("stageUpstreamArtifacts: %v", err)
	}
	if len(staged) != 1 || staged[0].SHA256 != validSHA || staged[0].SizeBytes != int64(len(payload)) {
		t.Fatalf("unexpected staged=%+v", staged)
	}
	gotBytes, err := os.ReadFile(filepath.Join(ws, "staged", "app.bin"))
	if err != nil || string(gotBytes) != payload {
		t.Fatalf("staged file content=%q err=%v, want %q", string(gotBytes), err, payload)
	}

	// Corrupted payload must ALWAYS fail SHA-256 verification even under ArtifactFailurePolicyWarn.
	dl.bodies["https://s3.local/app.bin"] = "tampered-bytes"
	job.Impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyWarn
	if _, err := prep.stageUpstreamArtifacts(ctx, att, job, ws); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch error, got %v", err)
	}

	// Missing required input: warn policy succeeds, fail policy fails.
	missingJob := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID:          upJobID,
			ArtifactInputs: []domain.ArtifactInput{{Path: "dist/missing.bin", Required: true}},
		}},
		Impact: domain.JobImpact{ArtifactFailurePolicy: domain.ArtifactFailurePolicyWarn},
	}
	if _, err := prep.stageUpstreamArtifacts(ctx, att, missingJob, ws); err != nil {
		t.Fatalf("warn policy should tolerate missing required artifact, got %v", err)
	}
	missingJob.Impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyFail
	if _, err := prep.stageUpstreamArtifacts(ctx, att, missingJob, ws); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("fail policy should reject missing required artifact, got %v", err)
	}

	// Symlink escape inside workspace must fail closed.
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(ws, "escape-link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	dl.bodies["https://s3.local/app.bin"] = payload
	symlinkJob := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID: upJobID,
			ArtifactInputs: []domain.ArtifactInput{{
				Path:     "dist/app.bin",
				Dest:     "escape-link/pwn.bin",
				Required: true,
			}},
		}},
	}
	if _, err := prep.stageUpstreamArtifacts(ctx, att, symlinkJob, ws); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink escape rejection, got %v", err)
	}
}

func TestMeasureArtifactUploadBodyStreamsAndSpoolsWithoutResponseCap(t *testing.T) {
	type nonSeekReader struct{ io.Reader }

	payload := strings.Repeat("0123456789abcdef", 1024) // 16 KiB > small MaxResponseBytes
	wantSum := sha256.Sum256([]byte(payload))
	wantSHA := hex.EncodeToString(wantSum[:])

	// Non-seekable stream spools to a temporary file (O(1) RAM) instead of
	// rejecting at MaxResponseBytes, and cleans up after use.
	ctx := context.Background()
	r, gotSHA, n, cleanup, err := measureArtifactUploadBody(ctx, nonSeekReader{strings.NewReader(payload)}, 0)
	defer cleanup()
	if err != nil || n != int64(len(payload)) || gotSHA != wantSHA {
		t.Fatalf("measureArtifactUploadBody(non-seekable) = (%v, %q, %d, %v), want sha=%q len=%d", r, gotSHA, n, err, wantSHA, len(payload))
	}
	spooledFile, ok := r.(*os.File)
	if !ok {
		t.Fatalf("expected non-seekable upload to spool to *os.File, got %T", r)
	}
	spooledPath := spooledFile.Name()
	gotBytes, err := io.ReadAll(r)
	cleanup()
	if err != nil || string(gotBytes) != payload {
		t.Fatalf("spooled upload content len=%d err=%v, want len=%d", len(gotBytes), err, len(payload))
	}
	if _, err := os.Stat(spooledPath); !os.IsNotExist(err) {
		t.Fatalf("expected spool temp file %s to be removed on cleanup, stat err=%v", spooledPath, err)
	}

	// Seekable file reader is snapshotted so concurrent mutation of the backing
	// file between measurement and PUT cannot cause digest/body drift.
	srcPath := filepath.Join(t.TempDir(), "mutable.bin")
	if err := os.WriteFile(srcPath, []byte(payload), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	srcFile, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = srcFile.Close() }()
	r2, gotSHA2, n2, cleanup2, err := measureArtifactUploadBody(ctx, srcFile, 0)
	defer cleanup2()
	if err != nil || n2 != int64(len(payload)) || gotSHA2 != wantSHA {
		t.Fatalf("measureArtifactUploadBody(seekable) = (%T, %q, %d, %v)", r2, gotSHA2, n2, err)
	}
	if err := os.WriteFile(srcPath, []byte("mutated-after-measure"), 0o600); err != nil {
		t.Fatalf("mutate source file: %v", err)
	}
	gotBytes2, err := io.ReadAll(r2)
	if err != nil || string(gotBytes2) != payload {
		t.Fatalf("snapshotted seekable content len=%d err=%v, want original payload len=%d", len(gotBytes2), err, len(payload))
	}

	// Already-canceled context must abort before reading the body.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	readCalled := false
	failReader := readerFunc(func(_ []byte) (int, error) {
		readCalled = true
		return 0, io.EOF
	})
	_, _, _, cleanup3, err := measureArtifactUploadBody(canceledCtx, failReader, 0)
	defer cleanup3()
	if err == nil || readCalled {
		t.Fatalf("expected canceled context to fail without reading body, err=%v readCalled=%v", err, readCalled)
	}

	// Configured maxBytes cap rejects oversized bodies before exhausting disk.
	_, _, _, cleanup4, err := measureArtifactUploadBody(ctx, nonSeekReader{strings.NewReader(payload)}, 1024)
	defer cleanup4()
	if !errors.Is(err, errArtifactLimitExceeded) {
		t.Fatalf("expected errArtifactLimitExceeded for oversized upload spool, got %v", err)
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestNodeClientUploadArtifactExceedsMaxResponseBytes(t *testing.T) {
	type nonSeekReader struct{ io.Reader }

	payload := strings.Repeat("artifact-chunk-", 300) // 4500 bytes > 512-byte MaxResponseBytes
	wantSum := sha256.Sum256([]byte(payload))
	wantSHA := hex.EncodeToString(wantSum[:])

	var mu sync.Mutex
	var uploadedBodies []string
	var presignReqs []PresignRequest
	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		uploadedBodies = append(uploadedBodies, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer storageSrv.Close()

	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req PresignRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		presignReqs = append(presignReqs, req)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Presign{
			URL:       storageSrv.URL + "/put",
			ExpiresAt: time.Now().Add(time.Minute),
		})
	}))
	defer nodeSrv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01J00000000000000000000001",
		Token:            "test-token",
		Version:          "1.0.0",
		MaxResponseBytes: 512,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}

	ctx := context.Background()
	attID := "att_01J00000000000000000000001"
	if err := client.UploadArtifact(ctx, attID, 1, "dist/a.bin", nonSeekReader{strings.NewReader(payload)}); err != nil {
		t.Fatalf("UploadArtifact(non-seekable > MaxResponseBytes): %v", err)
	}
	if err := client.UploadArtifact(ctx, attID, 1, "dist/b.bin", io.NewSectionReader(strings.NewReader(payload), 0, int64(len(payload)))); err != nil {
		t.Fatalf("UploadArtifact(SectionReader > MaxResponseBytes): %v", err)
	}
	// Canceled UploadArtifact must return without reading the body.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	readCalled := false
	if err := client.UploadArtifact(canceledCtx, attID, 1, "dist/c.bin", readerFunc(func(_ []byte) (int, error) {
		readCalled = true
		return 0, io.EOF
	})); err == nil || readCalled {
		t.Fatalf("expected canceled UploadArtifact to abort before reading body, err=%v readCalled=%v", err, readCalled)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(presignReqs) != 2 || len(uploadedBodies) != 2 {
		t.Fatalf("got %d presignReqs, %d uploadedBodies; want 2 each", len(presignReqs), len(uploadedBodies))
	}
	for i := range 2 {
		if presignReqs[i].SHA256 != wantSHA || presignReqs[i].SizeBytes == nil || *presignReqs[i].SizeBytes != int64(len(payload)) {
			t.Fatalf("presign[%d] = (sha=%q, size=%v), want (sha=%q, size=%d)", i, presignReqs[i].SHA256, presignReqs[i].SizeBytes, wantSHA, len(payload))
		}
		if uploadedBodies[i] != payload {
			t.Fatalf("uploadedBodies[%d] len=%d, want %d", i, len(uploadedBodies[i]), len(payload))
		}
	}
}

func TestNodeClientUploadArtifactSendsBoundHeadersAndCommitsOnlyOnSuccess(t *testing.T) {
	payload := "bound-upload-payload"
	wantSum := sha256.Sum256([]byte(payload))
	wantSHA := hex.EncodeToString(wantSum[:])

	var mu sync.Mutex
	var putHeaders []http.Header
	var commitReqs []CommitArtifactRequest
	failPut := false

	storageSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		putHeaders = append(putHeaders, r.Header.Clone())
		shouldFail := failPut
		mu.Unlock()
		_, _ = io.Copy(io.Discard, r.Body)
		if shouldFail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer storageSrv.Close()

	nodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/artifacts/presign"):
			_ = json.NewEncoder(w).Encode(Presign{
				URL:       storageSrv.URL + "/put",
				ExpiresAt: time.Now().Add(time.Minute),
				UploadID:  "upl_test_1",
				Headers: map[string]string{
					"Content-Length":        "20",
					"x-amz-checksum-sha256": "bound-checksum-b64",
				},
			})
		case strings.HasSuffix(r.URL.Path, "/artifacts/commit"):
			var req CommitArtifactRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			commitReqs = append(commitReqs, req)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(CommittedArtifact{
				ArtifactPath: req.ArtifactPath,
				SHA256:       wantSHA,
				SizeBytes:    int64(len(payload)),
				RecordedAt:   time.Now().UTC(),
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer nodeSrv.Close()

	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        []string{nodeSrv.URL},
		SystemID:         "sys_01J00000000000000000000001",
		Token:            "test-token",
		Version:          "1.0.0",
		MaxResponseBytes: 4096,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewNodeClient: %v", err)
	}

	ctx := context.Background()
	attID := "att_01J00000000000000000000001"
	if err := client.UploadArtifact(ctx, attID, 1, "dist/a.bin", strings.NewReader(payload)); err != nil {
		t.Fatalf("UploadArtifact(success): %v", err)
	}

	mu.Lock()
	failPut = true
	mu.Unlock()
	if err := client.UploadArtifact(ctx, attID, 1, "dist/a.bin", strings.NewReader(payload)); err == nil {
		t.Fatal("expected failed PUT to return error")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(putHeaders) != 2 {
		t.Fatalf("putHeaders=%d, want 2", len(putHeaders))
	}
	if got := putHeaders[0].Get("x-amz-checksum-sha256"); got != "bound-checksum-b64" {
		t.Fatalf("x-amz-checksum-sha256=%q, want bound-checksum-b64", got)
	}
	if len(commitReqs) != 1 || commitReqs[0].UploadID != "upl_test_1" || commitReqs[0].ArtifactPath != "dist/a.bin" {
		t.Fatalf("commitReqs=%+v, want exactly 1 commit for successful PUT only", commitReqs)
	}
}
