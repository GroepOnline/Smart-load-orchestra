package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCheckAttestationsByDigest(t *testing.T) {
	t.Parallel()
	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const otherDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ca := newTestAttestationCA(t)
	untrustedCA := newTestAttestationCA(t)

	t.Run("verified SLSA v1 attestation returns 0 (v0.3 and v0.2 bundles)", func(t *testing.T) {
		for _, v02 := range []bool{false, true} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("User-Agent") != sloToolUserAgent {
					t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
				}
				if r.Header.Get("Authorization") != "Bearer tok-secret" {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/attestations/"+validDigest {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
						subjectDigest:   validDigest,
						useV02CertChain: v02,
					})))
					return
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			var stderr bytes.Buffer
			rc := CheckAttestations(context.Background(), AttestationConfig{
				Repo:            "GroepOnline/Smart-load-orchestra",
				Digests:         []string{validDigest},
				Token:           "tok-secret",
				APIBaseURL:      srv.URL,
				TrustedMaterial: ca.trusted,
				Client:          srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 0 {
				t.Fatalf("v02=%v: rc=%d, want 0 (stderr=%s)", v02, rc, stderr.String())
			}
		}
	})

	t.Run("missing or invalid/forged/wrong-subject/wrong-workflow attestations return 1", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			status int
			body   string
		}{
			{"404", http.StatusNotFound, `{"message":"Not Found"}`},
			{"empty", http.StatusOK, `{"attestations":[]}`},
			{"non-slsa", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				predicateType: "https://spdx.dev/Document",
				subjectDigest: validDigest,
			})},
			{"unsigned", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				omitSignature: true,
			})},
			{"corrupt-signature", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				corruptSig:    true,
			})},
			{"tampered-payload", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				tamperPayload: true,
			})},
			{"untrusted-ca", http.StatusOK, untrustedCA.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
			})},
			{"wrong-subject-digest", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: otherDigest,
			})},
			{"wrong-signer-workflow", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest:  validDigest,
				signerWorkflow: "GroepOnline/Smart-load-orchestra/.github/workflows/pr-test.yml",
			})},
			{"wrong-repo", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest:  validDigest,
				repo:           "EvilOrg/Forked-repo",
				signerWorkflow: "EvilOrg/Forked-repo/.github/workflows/release.yml",
			})},
			{"wrong-issuer", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				issuer:        "https://accounts.google.com",
			})},
			{"missing-tlog-timestamp", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				omitTlog:      true,
			})},
			{"timestamp-outside-cert-validity", http.StatusOK, ca.makeBundleJSON(t, bundleFixtureOpts{
				subjectDigest: validDigest,
				signingTime:   time.Now().UTC().Add(2 * time.Hour),
			})},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			var stderr bytes.Buffer
			rc := CheckAttestations(context.Background(), AttestationConfig{
				Repo:            "GroepOnline/Smart-load-orchestra",
				Digests:         []string{validDigest},
				APIBaseURL:      srv.URL,
				TrustedMaterial: ca.trusted,
				Client:          srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 1 {
				t.Errorf("%s: rc=%d, want 1 (stderr=%s)", tc.name, rc, stderr.String())
			}
		}
	})

	t.Run("auth/api errors and invalid inputs fail closed with 2", func(t *testing.T) {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests, http.StatusInternalServerError} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			var stderr bytes.Buffer
			rc := CheckAttestations(context.Background(), AttestationConfig{
				Repo:            "GroepOnline/Smart-load-orchestra",
				Digests:         []string{validDigest},
				APIBaseURL:      srv.URL,
				TrustedMaterial: ca.trusted,
				Client:          srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 2 {
				t.Errorf("HTTP %d: rc=%d, want 2", status, rc)
			}
		}

		var stderr bytes.Buffer
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "bad-repo", Digests: []string{validDigest}, TrustedMaterial: ca.trusted}, &stderr); rc != 2 {
			t.Errorf("bad repo rc=%d, want 2", rc)
		}
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "o/r", Digests: []string{"sha256:short"}, TrustedMaterial: ca.trusted}, &stderr); rc != 2 {
			t.Errorf("bad digest rc=%d, want 2", rc)
		}
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Digests:         []string{validDigest},
			TrustedRootFile: filepath.Join(t.TempDir(), "missing-root.json"),
		}, &stderr); rc != 2 {
			t.Errorf("missing trusted root file rc=%d, want 2", rc)
		}
	})
}

func TestTrustedRootFileParsing(t *testing.T) {
	t.Parallel()
	ca := newTestAttestationCA(t)
	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	t.Run("Sigstore trusted_root.json format", func(t *testing.T) {
		trJSON := ca.trustedRootJSON(t, "https://fulcio.sigstore.dev", true, true)
		path := filepath.Join(t.TempDir(), "trusted_root.json")
		if err := os.WriteFile(path, trJSON, 0o600); err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: validDigest})))
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Digests:         []string{validDigest},
			APIBaseURL:      srv.URL,
			TrustedRootFile: path,
			Client:          srv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("bare PEM root certificate format is rejected", func(t *testing.T) {
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.rootDER})
		path := filepath.Join(t.TempDir(), "root.pem")
		if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := resolveTrustedMaterial(context.Background(), AttestationConfig{TrustedRootFile: path}); err == nil {
			t.Fatal("expected bare PEM trusted root file to be rejected")
		}
	})
}

func TestCheckAttestationsForReleaseTag(t *testing.T) {
	t.Parallel()
	ca := newTestAttestationCA(t)
	const (
		amd64Digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64Digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		ociDigest   = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		tagObjSHA   = "9999999999999999999999999999999999999999"
		commitASHA  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	sumsBytes := []byte("1111  chef-orchestrator_0.2.0-m4_linux_amd64.tar.gz\n")
	sumsHash := sha256.Sum256(sumsBytes)
	sumsDigest := "sha256:" + hex.EncodeToString(sumsHash[:])

	serveTagPeel := func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case "/repos/GroepOnline/Smart-load-orchestra/git/ref/tags/v0.2.0-m4":
			_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"` + tagObjSHA + `"}}`))
			return true
		case "/repos/GroepOnline/Smart-load-orchestra/git/tags/" + tagObjSHA:
			_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + commitASHA + `"}}`))
			return true
		default:
			return false
		}
	}

	t.Run("published release with all asset and OCI attestations returns 0 (including download fallback)", func(t *testing.T) {
		var apiSrv *httptest.Server
		apiSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveTagPeel(w, r) {
				return
			}
			switch r.URL.Path {
			case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v0.2.0-m4":
				rel := githubReleaseResponse{
					TagName: "v0.2.0-m4",
					Draft:   false,
					Assets: []githubReleaseAsset{
						{Name: "chef-orchestrator_0.2.0-m4_linux_amd64.tar.gz", Digest: amd64Digest},
						{Name: "chef-orchestrator_0.2.0-m4_linux_arm64.tar.gz", Digest: arm64Digest},
						// Intentionally omit Digest to exercise asset download SHA-256 fallback.
						{Name: "SHA256SUMS", URL: apiSrv.URL + "/download/SHA256SUMS"},
					},
				}
				_ = json.NewEncoder(w).Encode(rel)
			case "/download/SHA256SUMS":
				if r.Header.Get("Accept") != "application/octet-stream" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_, _ = w.Write(sumsBytes)
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest, sourceSHA: commitASHA})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest, sourceSHA: commitASHA})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest, sourceSHA: commitASHA})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: ociDigest, sourceSHA: commitASHA})))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer apiSrv.Close()

		ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			w.Header().Set("Docker-Content-Digest", ociDigest)
			w.WriteHeader(http.StatusOK)
		}))
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			Token:           "gh-tok",
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("draft release returns 1", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveTagPeel(w, r) {
				return
			}
			_ = json.NewEncoder(w).Encode(githubReleaseResponse{TagName: "v0.2.0-m4", Draft: true})
		}))
		defer apiSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			APIBaseURL:      apiSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), "still a draft") {
			t.Fatalf("rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("missing OCI attestation returns 1", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveTagPeel(w, r) {
				return
			}
			switch r.URL.Path {
			case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v0.2.0-m4":
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{
					TagName: "v0.2.0-m4",
					Draft:   false,
					Assets: []githubReleaseAsset{
						{Name: "chef-orchestrator_0.2.0-m4_linux_amd64.tar.gz", Digest: amd64Digest},
						{Name: "chef-orchestrator_0.2.0-m4_linux_arm64.tar.gz", Digest: arm64Digest},
						{Name: "SHA256SUMS", Digest: sumsDigest},
					},
				})
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest, sourceSHA: commitASHA})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest, sourceSHA: commitASHA})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest, sourceSHA: commitASHA})))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer apiSrv.Close()

		ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			w.Header().Set("Docker-Content-Digest", ociDigest)
			w.WriteHeader(http.StatusOK)
		}))
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), ociDigest) {
			t.Fatalf("rc=%d, want 1 mentioning %s (stderr=%s)", rc, ociDigest, stderr.String())
		}
	})

	t.Run("missing Docker-Content-Digest header fails closed with 2", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if serveTagPeel(w, r) {
				return
			}
			_ = json.NewEncoder(w).Encode(githubReleaseResponse{
				TagName: "v0.2.0-m4",
				Draft:   false,
				Assets: []githubReleaseAsset{
					{Name: "chef-orchestrator_0.2.0-m4_linux_amd64.tar.gz", Digest: amd64Digest},
					{Name: "chef-orchestrator_0.2.0-m4_linux_arm64.tar.gz", Digest: arm64Digest},
					{Name: "SHA256SUMS", Digest: sumsDigest},
				},
			})
		}))
		defer apiSrv.Close()

		ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("rc=%d, want 2 (stderr=%s)", rc, stderr.String())
		}
	})
}

// TestSourceBindingAdvanceMainRegression verifies the 1GR-2045 regression:
// after tagging commit A and advancing main to commit B, legitimate A passes
// while a valid repository signature reporting B cannot admit A for either
// release archives or the OCI manifest. Legacy tag retries may admit A only
// when an explicit signed target-source receipt from trusted refs/heads/main
// binds target_sha=A and the exact subject digests.
func TestSourceBindingAdvanceMainRegression(t *testing.T) {
	t.Parallel()
	ca := newTestAttestationCA(t)
	const (
		commitA     = "eaf5adc246c06bc209697830900bddefd67f8a72"
		commitB     = "8b5b26ed311827d2a10b88cadfafe3b9816d0a0b"
		tagObjSHA   = "7777777777777777777777777777777777777777"
		amd64Digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64Digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		sumsDigest  = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		ociDigest   = "sha256:3777c939d4e2b8570c834d363e9508760e22df5399a12c2f53a89d7041b077cd"
	)

	makeReleaseAndGHCR := func(t *testing.T, archiveSourceSHA, archiveRef, ociSourceSHA, ociRef string, receiptBytes []byte, receiptRef string) (*httptest.Server, *httptest.Server) {
		t.Helper()
		var receiptDigest string
		if len(receiptBytes) > 0 {
			h := sha256.Sum256(receiptBytes)
			receiptDigest = "sha256:" + hex.EncodeToString(h[:])
		}
		var apiSrv *httptest.Server
		apiSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/repos/GroepOnline/Smart-load-orchestra/git/ref/tags/v0.19.3-m4":
				_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"` + tagObjSHA + `"}}`))
			case "/repos/GroepOnline/Smart-load-orchestra/git/tags/" + tagObjSHA:
				_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + commitA + `"}}`))
			case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v0.19.3-m4":
				assets := []githubReleaseAsset{
					{Name: "chef-orchestrator_0.19.3-m4_linux_amd64.tar.gz", Digest: amd64Digest},
					{Name: "chef-orchestrator_0.19.3-m4_linux_arm64.tar.gz", Digest: arm64Digest},
					{Name: "SHA256SUMS", Digest: sumsDigest},
				}
				if len(receiptBytes) > 0 {
					assets = append(assets, githubReleaseAsset{
						Name: TargetSourceReceiptAssetName,
						URL:  apiSrv.URL + "/download/" + TargetSourceReceiptAssetName,
					})
				}
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{
					TagName: "v0.19.3-m4",
					Draft:   false,
					Assets:  assets,
				})
			case "/download/" + TargetSourceReceiptAssetName:
				_, _ = w.Write(receiptBytes)
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest, sourceSHA: archiveSourceSHA, sourceRef: archiveRef})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest, sourceSHA: archiveSourceSHA, sourceRef: archiveRef})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest, sourceSHA: archiveSourceSHA, sourceRef: archiveRef})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: ociDigest, sourceSHA: ociSourceSHA, sourceRef: ociRef})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + receiptDigest:
				if receiptDigest != "" && receiptRef != "" {
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: receiptDigest, sourceSHA: commitB, sourceRef: receiptRef})))
					return
				}
				w.WriteHeader(http.StatusNotFound)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			w.Header().Set("Docker-Content-Digest", ociDigest)
			w.WriteHeader(http.StatusOK)
		}))
		return apiSrv, ghcrSrv
	}

	t.Run("legitimate A signed at immutable tag ref passes for archives and OCI manifest", func(t *testing.T) {
		apiSrv, ghcrSrv := makeReleaseAndGHCR(t, commitA, "refs/tags/v0.19.3-m4", commitA, "refs/tags/v0.19.3-m4", nil, "")
		defer apiSrv.Close()
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.19.3-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.19.3-m4",
			SourceSHA:       commitA,
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("legitimate A failed: rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("valid repo signature reporting advanced main B cannot admit A (archives)", func(t *testing.T) {
		apiSrv, ghcrSrv := makeReleaseAndGHCR(t, commitB, "refs/heads/main", commitA, "refs/tags/v0.19.3-m4", nil, "")
		defer apiSrv.Close()
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Digests:         []string{amd64Digest, arm64Digest, sumsDigest},
			SourceSHA:       commitA,
			APIBaseURL:      apiSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 1 {
			t.Fatalf("archives signed at B admitted A: rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("valid repo signature reporting advanced main B cannot admit A (OCI manifest)", func(t *testing.T) {
		apiSrv, ghcrSrv := makeReleaseAndGHCR(t, commitA, "refs/tags/v0.19.3-m4", commitB, "refs/heads/main", nil, "")
		defer apiSrv.Close()
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Digests:         []string{ociDigest},
			SourceSHA:       commitA,
			APIBaseURL:      apiSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 1 {
			t.Fatalf("OCI manifest signed at B admitted A: rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}

		// Full tag check must also reject when OCI manifest reports B while tag peels to A.
		stderr.Reset()
		rcTag := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.19.3-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.19.3-m4",
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rcTag != 1 {
			t.Fatalf("full tag check admitted OCI manifest reporting B for tag A: rc=%d, want 1 (stderr=%s)", rcTag, stderr.String())
		}
	})

	t.Run("legacy tag retry with explicit signed target-source receipt from refs/heads/main admits A", func(t *testing.T) {
		receiptPath := filepath.Join(t.TempDir(), TargetSourceReceiptAssetName)
		receipt := TargetSourceReceipt{
			SchemaVersion:               TargetSourceReceiptSchemaVersion,
			Kind:                        TargetSourceReceiptKind,
			Repository:                  "GroepOnline/Smart-load-orchestra",
			Tag:                         "v0.19.3-m4",
			TargetSHA:                   commitA,
			WorkflowRef:                 trustedDefaultBranchRef,
			WorkflowSHA:                 commitB,
			RunID:                       "51951720608",
			RunAttempt:                  "2",
			LegacyTagWorkflowIneligible: true,
			Subjects: []TargetSourceReceiptSubject{
				{Name: "chef-orchestrator_0.19.3-m4_linux_amd64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(amd64Digest, "sha256:")}},
				{Name: "chef-orchestrator_0.19.3-m4_linux_arm64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(arm64Digest, "sha256:")}},
				{Name: "SHA256SUMS", Digest: map[string]string{"sha256": strings.TrimPrefix(sumsDigest, "sha256:")}},
				{Name: "ghcr.io/groeponline/chef-relay", Digest: map[string]string{"sha256": strings.TrimPrefix(ociDigest, "sha256:")}},
			},
		}
		if err := WriteTargetSourceReceipt(receiptPath, receipt); err != nil {
			t.Fatalf("write receipt: %v", err)
		}
		receiptBytes, err := os.ReadFile(receiptPath)
		if err != nil {
			t.Fatalf("read receipt: %v", err)
		}

		apiSrv, ghcrSrv := makeReleaseAndGHCR(t, commitB, trustedDefaultBranchRef, commitB, trustedDefaultBranchRef, receiptBytes, trustedDefaultBranchRef)
		defer apiSrv.Close()
		defer ghcrSrv.Close()

		// Without AllowLegacyReceipt, B still cannot admit A.
		var stderr bytes.Buffer
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.19.3-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.19.3-m4",
			SourceSHA:       commitA,
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedMaterial: ca.trusted,
			Client:          apiSrv.Client(),
		}, &stderr); rc != 1 {
			t.Fatalf("without legacy receipt enabled, rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}

		// With AllowLegacyReceipt enabled and signed trusted default-branch receipt, A is admitted.
		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Owner:              "groeponline",
			ImageVersion:       "0.19.3-m4",
			SourceSHA:          commitA,
			AllowLegacyReceipt: true,
			APIBaseURL:         apiSrv.URL,
			GHCRBaseURL:        ghcrSrv.URL,
			TrustedMaterial:    ca.trusted,
			Client:             apiSrv.Client(),
		}, &stderr); rc != 0 {
			t.Fatalf("with signed legacy receipt enabled, rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}

		// A receipt signed from a non-main branch must be rejected.
		badRefAPI, badRefGHCR := makeReleaseAndGHCR(t, commitB, trustedDefaultBranchRef, commitB, trustedDefaultBranchRef, receiptBytes, "refs/heads/untrusted-branch")
		defer badRefAPI.Close()
		defer badRefGHCR.Close()
		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Owner:              "groeponline",
			ImageVersion:       "0.19.3-m4",
			SourceSHA:          commitA,
			AllowLegacyReceipt: true,
			APIBaseURL:         badRefAPI.URL,
			GHCRBaseURL:        badRefGHCR.URL,
			TrustedMaterial:    ca.trusted,
			Client:             badRefAPI.Client(),
		}, &stderr); rc != 1 {
			t.Fatalf("receipt signed on non-main branch should be rejected: rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("split archive and OCI release receipts admit both --tag and --digest modes", func(t *testing.T) {
		tmpDir := t.TempDir()
		archiveReceiptPath := filepath.Join(tmpDir, TargetSourceReceiptAssetName)
		archiveReceipt := TargetSourceReceipt{
			SchemaVersion:               TargetSourceReceiptSchemaVersion,
			Kind:                        TargetSourceReceiptKind,
			Repository:                  "GroepOnline/Smart-load-orchestra",
			Tag:                         "v0.19.3-m4",
			TargetSHA:                   commitA,
			WorkflowRef:                 trustedDefaultBranchRef,
			WorkflowSHA:                 commitB,
			RunID:                       "51951720608",
			RunAttempt:                  "2",
			LegacyTagWorkflowIneligible: true,
			Subjects: []TargetSourceReceiptSubject{
				{Name: "chef-orchestrator_0.19.3-m4_linux_amd64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(amd64Digest, "sha256:")}},
				{Name: "chef-orchestrator_0.19.3-m4_linux_arm64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(arm64Digest, "sha256:")}},
				{Name: "SHA256SUMS", Digest: map[string]string{"sha256": strings.TrimPrefix(sumsDigest, "sha256:")}},
			},
		}
		if err := WriteTargetSourceReceipt(archiveReceiptPath, archiveReceipt); err != nil {
			t.Fatalf("write archive receipt: %v", err)
		}
		archiveReceiptBytes, err := os.ReadFile(archiveReceiptPath)
		if err != nil {
			t.Fatalf("read archive receipt: %v", err)
		}
		archiveSum := sha256.Sum256(archiveReceiptBytes)
		archiveReceiptDigest := "sha256:" + hex.EncodeToString(archiveSum[:])

		ociReceiptPath := filepath.Join(tmpDir, OCITargetSourceReceiptAssetName)
		ociReceipt := TargetSourceReceipt{
			SchemaVersion:               TargetSourceReceiptSchemaVersion,
			Kind:                        TargetSourceReceiptKind,
			Repository:                  "GroepOnline/Smart-load-orchestra",
			Tag:                         "v0.19.3-m4",
			TargetSHA:                   commitA,
			WorkflowRef:                 trustedDefaultBranchRef,
			WorkflowSHA:                 commitB,
			RunID:                       "51951720609",
			RunAttempt:                  "1",
			LegacyTagWorkflowIneligible: true,
			Subjects: []TargetSourceReceiptSubject{
				{Name: "ghcr.io/groeponline/chef-relay", Digest: map[string]string{"sha256": strings.TrimPrefix(ociDigest, "sha256:")}},
			},
		}
		if err := WriteTargetSourceReceipt(ociReceiptPath, ociReceipt); err != nil {
			t.Fatalf("write oci receipt: %v", err)
		}
		ociReceiptBytes, err := os.ReadFile(ociReceiptPath)
		if err != nil {
			t.Fatalf("read oci receipt: %v", err)
		}
		ociSum := sha256.Sum256(ociReceiptBytes)
		ociReceiptDigest := "sha256:" + hex.EncodeToString(ociSum[:])

		newSplitServer := func(includeOCIReceipt bool) (*httptest.Server, *httptest.Server) {
			var apiSrv *httptest.Server
			apiSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/GroepOnline/Smart-load-orchestra/git/ref/tags/v0.19.3-m4":
					_, _ = w.Write([]byte(`{"object":{"type":"tag","sha":"` + tagObjSHA + `"}}`))
				case "/repos/GroepOnline/Smart-load-orchestra/git/tags/" + tagObjSHA:
					_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + commitA + `"}}`))
				case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v0.19.3-m4":
					assets := []githubReleaseAsset{
						{Name: "chef-orchestrator_0.19.3-m4_linux_amd64.tar.gz", Digest: amd64Digest},
						{Name: "chef-orchestrator_0.19.3-m4_linux_arm64.tar.gz", Digest: arm64Digest},
						{Name: "SHA256SUMS", Digest: sumsDigest},
						{Name: TargetSourceReceiptAssetName, URL: apiSrv.URL + "/download/" + TargetSourceReceiptAssetName},
					}
					if includeOCIReceipt {
						assets = append(assets, githubReleaseAsset{
							Name: OCITargetSourceReceiptAssetName,
							URL:  apiSrv.URL + "/download/" + OCITargetSourceReceiptAssetName,
						})
					}
					_ = json.NewEncoder(w).Encode(githubReleaseResponse{
						TagName: "v0.19.3-m4",
						Draft:   false,
						Assets:  assets,
					})
				case "/download/" + TargetSourceReceiptAssetName:
					_, _ = w.Write(archiveReceiptBytes)
				case "/download/" + OCITargetSourceReceiptAssetName:
					_, _ = w.Write(ociReceiptBytes)
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
						subjectDigest:     ociDigest,
						sourceSHA:         commitB,
						sourceRef:         trustedDefaultBranchRef,
						invocationID:      "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51951720609/attempts/1",
						certInvocationURI: "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51951720609/attempts/1",
					})))
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + archiveReceiptDigest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: archiveReceiptDigest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociReceiptDigest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: ociReceiptDigest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/token" {
					_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
					return
				}
				w.Header().Set("Docker-Content-Digest", ociDigest)
				w.WriteHeader(http.StatusOK)
			}))
			return apiSrv, ghcrSrv
		}

		apiSrv, ghcrSrv := newSplitServer(true)
		defer apiSrv.Close()
		defer ghcrSrv.Close()

		// Full --tag check admits archives via RELEASE_TARGET_SOURCE_RECEIPT.json and OCI via OCI_TARGET_SOURCE_RECEIPT.json.
		var stderr bytes.Buffer
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Owner:              "groeponline",
			ImageVersion:       "0.19.3-m4",
			SourceSHA:          commitA,
			AllowLegacyReceipt: true,
			APIBaseURL:         apiSrv.URL,
			GHCRBaseURL:        ghcrSrv.URL,
			TrustedMaterial:    ca.trusted,
			Client:             apiSrv.Client(),
		}, &stderr); rc != 0 {
			t.Fatalf("--tag mode with split receipts failed: rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}

		// --digest mode with --tag and --allow-legacy-receipt fetches OCI_TARGET_SOURCE_RECEIPT.json from GitHub Release.
		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Digests:            []string{ociDigest},
			SourceSHA:          commitA,
			RequireInvocation:  true,
			AllowLegacyReceipt: true,
			APIBaseURL:         apiSrv.URL,
			TrustedMaterial:    ca.trusted,
			Client:             apiSrv.Client(),
		}, &stderr); rc != 0 {
			t.Fatalf("--digest mode with persisted OCI receipt failed: rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}

		// --digest mode with --tag and --allow-legacy-receipt without --source-sha peels the tag to derive expectedSourceSHA.
		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Digests:            []string{ociDigest},
			RequireInvocation:  true,
			AllowLegacyReceipt: true,
			APIBaseURL:         apiSrv.URL,
			TrustedMaterial:    ca.trusted,
			Client:             apiSrv.Client(),
		}, &stderr); rc != 0 {
			t.Fatalf("--digest mode with --tag and persisted OCI receipt (no --source-sha) failed: rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}

		// Missing OCI_TARGET_SOURCE_RECEIPT.json fails closed with exit code 1 in both --tag and --digest modes.
		missingOCISrv, missingOCIGHCR := newSplitServer(false)
		defer missingOCISrv.Close()
		defer missingOCIGHCR.Close()

		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Owner:              "groeponline",
			ImageVersion:       "0.19.3-m4",
			SourceSHA:          commitA,
			AllowLegacyReceipt: true,
			APIBaseURL:         missingOCISrv.URL,
			GHCRBaseURL:        missingOCIGHCR.URL,
			TrustedMaterial:    ca.trusted,
			Client:             missingOCISrv.Client(),
		}, &stderr); rc != 1 {
			t.Fatalf("--tag mode without OCI receipt should fail closed: rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
		if !strings.Contains(stderr.String(), "missing verified SLSA provenance attestation(s) for: "+ociDigest) {
			t.Fatalf("--tag mode without OCI receipt should report missing OCI digest %s, got: %s", ociDigest, stderr.String())
		}

		stderr.Reset()
		if rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:               "GroepOnline/Smart-load-orchestra",
			Tag:                "v0.19.3-m4",
			Digests:            []string{ociDigest},
			SourceSHA:          commitA,
			RequireInvocation:  true,
			AllowLegacyReceipt: true,
			APIBaseURL:         missingOCISrv.URL,
			TrustedMaterial:    ca.trusted,
			Client:             missingOCISrv.Client(),
		}, &stderr); rc != 1 {
			t.Fatalf("--digest mode without OCI receipt should fail closed: rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
		if !strings.Contains(stderr.String(), "missing verified SLSA provenance attestation(s) for: "+ociDigest) {
			t.Fatalf("--digest mode without OCI receipt should report missing OCI digest %s, got: %s", ociDigest, stderr.String())
		}

		// Draft or missing release in --digest --tag --allow-legacy-receipt mode logs reason to stderr.
		for _, tc := range []struct {
			name    string
			draft   bool
			notFnd  bool
			wantLog string
		}{
			{name: "404 release", notFnd: true, wantLog: "GitHub Release v0.19.3-m4 not found or still a draft (HTTP 404)"},
			{name: "draft release", draft: true, wantLog: "GitHub Release v0.19.3-m4 is still a draft"},
		} {
			relSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v0.19.3-m4":
					if tc.notFnd {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					_ = json.NewEncoder(w).Encode(githubReleaseResponse{TagName: "v0.19.3-m4", Draft: tc.draft})
				case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
					_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: ociDigest, sourceSHA: commitB, sourceRef: trustedDefaultBranchRef})))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			stderr.Reset()
			rc := CheckAttestations(context.Background(), AttestationConfig{
				Repo:               "GroepOnline/Smart-load-orchestra",
				Tag:                "v0.19.3-m4",
				Digests:            []string{ociDigest},
				SourceSHA:          commitA,
				AllowLegacyReceipt: true,
				APIBaseURL:         relSrv.URL,
				TrustedMaterial:    ca.trusted,
				Client:             relSrv.Client(),
			}, &stderr)
			relSrv.Close()
			if rc != 1 {
				t.Fatalf("%s: expected rc=1, got %d (stderr=%s)", tc.name, rc, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantLog) {
				t.Fatalf("%s: expected stderr to contain %q, got: %s", tc.name, tc.wantLog, stderr.String())
			}
		}
	})
}
