package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func makeAttestationBundleJSON(predicateType string) string {
	stmt := map[string]any{
		"_type":         "https://in-toto.io/Statement/v1",
		"predicateType": predicateType,
	}
	rawStmt, _ := json.Marshal(stmt)
	resp := map[string]any{
		"attestations": []map[string]any{
			{
				"bundle": map[string]any{
					"dsseEnvelope": map[string]any{
						"payloadType": "application/vnd.in-toto+json",
						"payload":     base64.StdEncoding.EncodeToString(rawStmt),
					},
				},
			},
		},
	}
	out, _ := json.Marshal(resp)
	return string(out)
}

func TestCheckAttestationsByDigest(t *testing.T) {
	t.Parallel()
	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	t.Run("verified SLSA v1 attestation returns 0", func(t *testing.T) {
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
				_, _ = w.Write([]byte(makeAttestationBundleJSON(slsaProvenanceV1Type)))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:       "GroepOnline/Smart-load-orchestra",
			Digests:    []string{validDigest},
			Token:      "tok-secret",
			APIBaseURL: srv.URL,
			Client:     srv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("missing attestation (404, empty list, or wrong predicate) returns 1", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			status int
			body   string
		}{
			{"404", http.StatusNotFound, `{"message":"Not Found"}`},
			{"empty", http.StatusOK, `{"attestations":[]}`},
			{"non-slsa", http.StatusOK, makeAttestationBundleJSON("https://spdx.dev/Document")},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			var stderr bytes.Buffer
			rc := CheckAttestations(context.Background(), AttestationConfig{
				Repo:       "GroepOnline/Smart-load-orchestra",
				Digests:    []string{validDigest},
				APIBaseURL: srv.URL,
				Client:     srv.Client(),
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
				Repo:       "GroepOnline/Smart-load-orchestra",
				Digests:    []string{validDigest},
				APIBaseURL: srv.URL,
				Client:     srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 2 {
				t.Errorf("HTTP %d: rc=%d, want 2", status, rc)
			}
		}

		var stderr bytes.Buffer
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "bad-repo", Digests: []string{validDigest}}, &stderr); rc != 2 {
			t.Errorf("bad repo rc=%d, want 2", rc)
		}
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "o/r", Digests: []string{"sha256:short"}}, &stderr); rc != 2 {
			t.Errorf("bad digest rc=%d, want 2", rc)
		}
	})
}

func TestCheckAttestationsForReleaseTag(t *testing.T) {
	t.Parallel()
	const (
		amd64Digest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64Digest = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		ociDigest   = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	)
	sumsBytes := []byte("1111  chef-orchestrator_0.2.0-m4_linux_amd64.tar.gz\n")
	sumsHash := sha256.Sum256(sumsBytes)
	sumsDigest := "sha256:" + hex.EncodeToString(sumsHash[:])

	t.Run("published release with all asset and OCI attestations returns 0 (including download fallback)", func(t *testing.T) {
		var apiSrv *httptest.Server
		apiSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest,
				"/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest,
				"/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest,
				"/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
				_, _ = w.Write([]byte(makeAttestationBundleJSON(slsaProvenanceV1Type)))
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
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v0.2.0-m4",
			Owner:        "groeponline",
			ImageVersion: "0.2.0-m4",
			Token:        "gh-tok",
			APIBaseURL:   apiSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       apiSrv.Client(),
		}, &stderr)
		if rc != 0 {
			t.Fatalf("rc=%d, want 0 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("draft release returns 1", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(githubReleaseResponse{TagName: "v0.2.0-m4", Draft: true})
		}))
		defer apiSrv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v0.2.0-m4",
			Owner:        "groeponline",
			ImageVersion: "0.2.0-m4",
			APIBaseURL:   apiSrv.URL,
			Client:       apiSrv.Client(),
		}, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), "still a draft") {
			t.Fatalf("rc=%d, want 1 (stderr=%s)", rc, stderr.String())
		}
	})

	t.Run("missing OCI attestation returns 1", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest,
				"/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest,
				"/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(makeAttestationBundleJSON(slsaProvenanceV1Type)))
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
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v0.2.0-m4",
			Owner:        "groeponline",
			ImageVersion: "0.2.0-m4",
			APIBaseURL:   apiSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       apiSrv.Client(),
		}, &stderr)
		if rc != 1 || !strings.Contains(stderr.String(), ociDigest) {
			t.Fatalf("rc=%d, want 1 mentioning %s (stderr=%s)", rc, ociDigest, stderr.String())
		}
	})

	t.Run("missing Docker-Content-Digest header fails closed with 2", func(t *testing.T) {
		apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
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
			Repo:         "GroepOnline/Smart-load-orchestra",
			Tag:          "v0.2.0-m4",
			Owner:        "groeponline",
			ImageVersion: "0.2.0-m4",
			APIBaseURL:   apiSrv.URL,
			GHCRBaseURL:  ghcrSrv.URL,
			Client:       apiSrv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("rc=%d, want 2 (stderr=%s)", rc, stderr.String())
		}
	})
}
