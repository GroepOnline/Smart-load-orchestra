package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func makeSLSAAttestationJSON(t *testing.T, digest string, predicateType string) []byte {
	t.Helper()
	hexDigest := strings.TrimPrefix(digest, "sha256:")
	stmt := map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": predicateType,
		"subject": []map[string]any{
			{
				"name":   "artifact",
				"digest": map[string]string{"sha256": hexDigest},
			},
		},
	}
	rawStmt, err := json.Marshal(stmt)
	if err != nil {
		t.Fatal(err)
	}
	resp := map[string]any{
		"attestations": []map[string]any{
			{
				"bundle": map[string]any{
					"dsseEnvelope": map[string]any{
						"payloadType": inTotoPayloadType,
						"payload":     base64.StdEncoding.EncodeToString(rawStmt),
						"signatures":  []map[string]string{{"sig": "abc"}},
					},
				},
			},
		},
	}
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestCheckDigestAttestation(t *testing.T) {
	t.Parallel()
	digest := "sha256:" + strings.Repeat("a", 64)

	t.Run("valid SLSA attestation returns 0", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("User-Agent") != sloToolUserAgent {
				t.Errorf("unexpected User-Agent: %q", r.Header.Get("User-Agent"))
			}
			if r.Header.Get("Authorization") != "Bearer tok" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/attestations/"+digest {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(makeSLSAAttestationJSON(t, digest, slsaProvenanceV1PredicateType))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckDigestAttestation(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Digest:       digest,
			Token:        "tok",
			GitHubAPIURL: srv.URL,
			Client:       srv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("404 or wrong predicateType returns 1", func(t *testing.T) {
		srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv404.Close()

		var stderr bytes.Buffer
		rc := CheckDigestAttestation(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Digest:       digest,
			GitHubAPIURL: srv404.URL,
			Client:       srv404.Client(),
		}, &stderr)
		if rc != 1 {
			t.Fatalf("404 rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}

		srvWrongPred := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(makeSLSAAttestationJSON(t, digest, "https://example.com/other/v1"))
		}))
		defer srvWrongPred.Close()

		stderr.Reset()
		rc = CheckDigestAttestation(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Digest:       digest,
			GitHubAPIURL: srvWrongPred.URL,
			Client:       srvWrongPred.Client(),
		}, &stderr)
		if rc != 1 {
			t.Fatalf("wrong predicate rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("403 or 500 or invalid input returns 2", func(t *testing.T) {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusInternalServerError} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			var stderr bytes.Buffer
			rc := CheckDigestAttestation(context.Background(), AttestationConfig{
				Repo:         "GroepOnline/Smart-load-orchestra",
				Digest:       digest,
				GitHubAPIURL: srv.URL,
				Client:       srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 2 {
				t.Fatalf("status %d: rc=%d, want 2 (stderr=%s)", status, rc, stderr.String())
			}
		}

		var stderr bytes.Buffer
		if rc := CheckDigestAttestation(context.Background(), AttestationConfig{Repo: "bad", Digest: digest}, &stderr); rc != 2 {
			t.Fatalf("bad repo rc=%d, want 2", rc)
		}
		if rc := CheckDigestAttestation(context.Background(), AttestationConfig{Repo: "o/r", Digest: "sha256:short"}, &stderr); rc != 2 {
			t.Fatalf("bad digest rc=%d, want 2", rc)
		}
	})
}

func TestCheckReleaseAttestations(t *testing.T) {
	t.Parallel()

	amd64Digest := "sha256:" + strings.Repeat("1", 64)
	arm64Digest := "sha256:" + strings.Repeat("2", 64)
	sumsDigest := "sha256:" + strings.Repeat("3", 64)
	ociDigest := "sha256:" + strings.Repeat("4", 64)

	t.Run("all 3 assets and OCI digest attested returns 0", func(t *testing.T) {
		attested := map[string]bool{
			amd64Digest: true,
			arm64Digest: true,
			sumsDigest:  true,
			ociDigest:   true,
		}
		ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v1.2.3-m4" {
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{
					Assets: []githubReleaseAsset{
						{Name: "chef-orchestrator_1.2.3-m4_linux_amd64.tar.gz", Digest: amd64Digest},
						{Name: "chef-orchestrator_1.2.3-m4_linux_arm64.tar.gz", Digest: arm64Digest},
						{Name: "SHA256SUMS", Digest: sumsDigest},
					},
				})
				return
			}
			const prefix = "/repos/GroepOnline/Smart-load-orchestra/attestations/"
			if strings.HasPrefix(r.URL.Path, prefix) {
				d := strings.TrimPrefix(r.URL.Path, prefix)
				if attested[d] {
					_, _ = w.Write(makeSLSAAttestationJSON(t, d, slsaProvenanceV1PredicateType))
					return
				}
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ghSrv.Close()

		ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			if r.URL.Path == "/v2/groeponline/chef-relay/manifests/1.2.3-m4" ||
				r.URL.Path == "/v2/groeponline/chef-relay/manifests/v1.2.3-m4" {
				w.Header().Set("Docker-Content-Digest", ociDigest)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer ghcrSrv.Close()

		var stderr bytes.Buffer
		rc := CheckReleaseAttestations(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v1.2.3-m4",
			Token:        "gh-tok",
			Actor:        "bot",
			GitHubAPIURL: ghSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       ghSrv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("falls back to SHA256SUMS download when API digest omitted", func(t *testing.T) {
		sumsBody := fmt.Sprintf("%s  chef-orchestrator_1.2.3_linux_amd64.tar.gz\n%s  chef-orchestrator_1.2.3_linux_arm64.tar.gz\n",
			strings.TrimPrefix(amd64Digest, "sha256:"),
			strings.TrimPrefix(arm64Digest, "sha256:"),
		)
		sumHash := sha256.Sum256([]byte(sumsBody))
		computedSumsDigest := "sha256:" + hex.EncodeToString(sumHash[:])

		attested := map[string]bool{
			amd64Digest:        true,
			arm64Digest:        true,
			computedSumsDigest: true,
			ociDigest:          true,
		}
		var ghSrv *httptest.Server
		ghSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v1.2.3":
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{
					Assets: []githubReleaseAsset{
						{Name: "chef-orchestrator_1.2.3_linux_amd64.tar.gz"},
						{Name: "chef-orchestrator_1.2.3_linux_arm64.tar.gz"},
						{Name: "SHA256SUMS", URL: ghSrv.URL + "/download/SHA256SUMS"},
					},
				})
			case "/download/SHA256SUMS":
				_, _ = w.Write([]byte(sumsBody))
			default:
				const prefix = "/repos/GroepOnline/Smart-load-orchestra/attestations/"
				if strings.HasPrefix(r.URL.Path, prefix) {
					d := strings.TrimPrefix(r.URL.Path, prefix)
					if attested[d] {
						_, _ = w.Write(makeSLSAAttestationJSON(t, d, slsaProvenanceV1PredicateType))
						return
					}
				}
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ghSrv.Close()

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
		rc := CheckReleaseAttestations(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v1.2.3",
			GitHubAPIURL: ghSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       ghSrv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("fallback rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("missing OCI or asset attestation returns 1", func(t *testing.T) {
		for _, dropDigest := range []string{amd64Digest, sumsDigest, ociDigest} {
			attested := map[string]bool{
				amd64Digest: true,
				arm64Digest: true,
				sumsDigest:  true,
				ociDigest:   true,
			}
			attested[dropDigest] = false

			ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v1.2.3" {
					_ = json.NewEncoder(w).Encode(githubReleaseResponse{
						Assets: []githubReleaseAsset{
							{Name: "chef-orchestrator_1.2.3_linux_amd64.tar.gz", Digest: amd64Digest},
							{Name: "chef-orchestrator_1.2.3_linux_arm64.tar.gz", Digest: arm64Digest},
							{Name: "SHA256SUMS", Digest: sumsDigest},
						},
					})
					return
				}
				const prefix = "/repos/GroepOnline/Smart-load-orchestra/attestations/"
				if strings.HasPrefix(r.URL.Path, prefix) {
					d := strings.TrimPrefix(r.URL.Path, prefix)
					if attested[d] {
						_, _ = w.Write(makeSLSAAttestationJSON(t, d, slsaProvenanceV1PredicateType))
						return
					}
				}
				w.WriteHeader(http.StatusNotFound)
			}))
			ghcrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/token" {
					_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
					return
				}
				w.Header().Set("Docker-Content-Digest", ociDigest)
				w.WriteHeader(http.StatusOK)
			}))

			var stderr bytes.Buffer
			rc := CheckReleaseAttestations(context.Background(), AttestationConfig{
				Repo:         "GroepOnline/Smart-load-orchestra",
				Tag:          "v1.2.3",
				GitHubAPIURL: ghSrv.URL,
				GHCRBaseURL:  ghcrSrv.URL,
				Client:       ghSrv.Client(),
			}, &stderr)
			ghSrv.Close()
			ghcrSrv.Close()
			if rc != 1 || !strings.Contains(stderr.String(), "missing valid SLSA provenance attestation") {
				t.Fatalf("dropped %s: rc=%d, want 1 (stderr=%s)", dropDigest, rc, stderr.String())
			}
		}
	})

	t.Run("API auth error or missing GHCR digest header fails closed with 2", func(t *testing.T) {
		ghSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/repos/GroepOnline/Smart-load-orchestra/releases/tags/v1.2.3" {
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{
					Assets: []githubReleaseAsset{
						{Name: "chef-orchestrator_1.2.3_linux_amd64.tar.gz", Digest: amd64Digest},
						{Name: "chef-orchestrator_1.2.3_linux_arm64.tar.gz", Digest: arm64Digest},
						{Name: "SHA256SUMS", Digest: sumsDigest},
					},
				})
				return
			}
			w.WriteHeader(http.StatusForbidden)
		}))
		defer ghSrv.Close()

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
		rc := CheckReleaseAttestations(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v1.2.3",
			GitHubAPIURL: ghSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       ghSrv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("403 attestation rc=%d, want 2 (stderr=%s)", rc, stderr.String())
		}

		// Missing Docker-Content-Digest header fails closed with 2.
		ghcrNoDigest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-tok"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer ghcrNoDigest.Close()

		stderr.Reset()
		rc = CheckReleaseAttestations(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v1.2.3",
			GitHubAPIURL: ghSrv.URL,
			GHCRBaseURL:  ghcrNoDigest.URL,
			Client:       ghSrv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("missing digest header rc=%d, want 2 (stderr=%s)", rc, stderr.String())
		}
	})
}
