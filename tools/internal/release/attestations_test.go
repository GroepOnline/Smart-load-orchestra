package release

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testAttestationCA struct {
	rootCert *x509.Certificate
	rootKey  *ecdsa.PrivateKey
	rootDER  []byte
	pool     *x509.CertPool
}

func newTestAttestationCA(t *testing.T) *testAttestationCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test Fulcio Root CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testAttestationCA{
		rootCert: cert,
		rootKey:  key,
		rootDER:  der,
		pool:     pool,
	}
}

type bundleFixtureOpts struct {
	predicateType   string
	subjectDigest   string
	repo            string
	signerWorkflow  string
	issuer          string
	signingTime     time.Time
	omitSignature   bool
	corruptSig      bool
	tamperPayload   bool
	omitTlog        bool
	useV02CertChain bool
}

func (ca *testAttestationCA) makeBundleJSON(t *testing.T, opts bundleFixtureOpts) string {
	t.Helper()
	if opts.predicateType == "" {
		opts.predicateType = slsaProvenanceV1Type
	}
	if opts.repo == "" {
		opts.repo = "GroepOnline/Smart-load-orchestra"
	}
	if opts.signerWorkflow == "" {
		opts.signerWorkflow = opts.repo + "/.github/workflows/release.yml"
	}
	if opts.issuer == "" {
		opts.issuer = githubActionsOIDCIssuer
	}
	now := time.Now().UTC()
	if opts.signingTime.IsZero() {
		opts.signingTime = now
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	signerURI, err := url.Parse("https://github.com/" + opts.signerWorkflow + "@refs/tags/v0.2.0-m4")
	if err != nil {
		t.Fatalf("parse signer URI: %v", err)
	}
	marshalUTF8 := func(s string) []byte {
		b, err := asn1.MarshalWithParams(s, "utf8")
		if err != nil {
			t.Fatalf("asn1 marshal %q: %v", s, err)
		}
		return b
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    now.Add(-5 * time.Minute),
		NotAfter:     now.Add(5 * time.Minute),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageCodeSigning},
		URIs:         []*url.URL{signerURI},
		ExtraExtensions: []pkix.Extension{
			{Id: oidFulcioIssuerV2, Value: marshalUTF8(opts.issuer)},
			{Id: oidFulcioSourceRepoURIV2, Value: marshalUTF8("https://github.com/" + opts.repo)},
			{Id: oidFulcioBuildSignerURIV2, Value: marshalUTF8(signerURI.String())},
		},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca.rootCert, &leafKey.PublicKey, ca.rootKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}

	subjectHex := strings.TrimPrefix(opts.subjectDigest, "sha256:")
	stmt := map[string]any{
		"_type":         inTotoStatementV1Type,
		"predicateType": opts.predicateType,
		"subject": []map[string]any{
			{
				"name":   "artifact",
				"digest": map[string]string{"sha256": subjectHex},
			},
		},
	}
	rawStmt, err := json.Marshal(stmt)
	if err != nil {
		t.Fatalf("marshal statement: %v", err)
	}
	pae := dssePAE(inTotoPayloadType, rawStmt)
	digest := sha256.Sum256(pae)
	sigBytes, err := ecdsa.SignASN1(rand.Reader, leafKey, digest[:])
	if err != nil {
		t.Fatalf("sign PAE: %v", err)
	}
	if opts.corruptSig && len(sigBytes) > 0 {
		sigBytes[len(sigBytes)-1] ^= 0xff
	}
	payloadToEncode := rawStmt
	if opts.tamperPayload {
		stmt["subject"] = []map[string]any{{"name": "tampered", "digest": map[string]string{"sha256": subjectHex}}}
		payloadToEncode, _ = json.Marshal(stmt)
	}

	var sigs []map[string]any
	if !opts.omitSignature {
		sigs = []map[string]any{{"sig": base64.StdEncoding.EncodeToString(sigBytes)}}
	}

	vm := map[string]any{}
	if opts.useV02CertChain {
		vm["x509CertificateChain"] = map[string]any{
			"certificates": []map[string]any{
				{"rawBytes": base64.StdEncoding.EncodeToString(leafDER)},
			},
		}
	} else {
		vm["certificate"] = map[string]any{
			"rawBytes": base64.StdEncoding.EncodeToString(leafDER),
		}
	}
	if !opts.omitTlog {
		vm["tlogEntries"] = []map[string]any{
			{"integratedTime": opts.signingTime.Unix()},
		}
	}

	resp := map[string]any{
		"attestations": []map[string]any{
			{
				"bundle": map[string]any{
					"mediaType":            "application/vnd.dev.sigstore.bundle.v0.3+json",
					"verificationMaterial": vm,
					"dsseEnvelope": map[string]any{
						"payloadType": inTotoPayloadType,
						"payload":     base64.StdEncoding.EncodeToString(payloadToEncode),
						"signatures":  sigs,
					},
				},
			},
		},
	}
	out, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	return string(out)
}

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
				TrustedRootPool: ca.pool,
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
				TrustedRootPool: ca.pool,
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
				TrustedRootPool: ca.pool,
				Client:          srv.Client(),
			}, &stderr)
			srv.Close()
			if rc != 2 {
				t.Errorf("HTTP %d: rc=%d, want 2", status, rc)
			}
		}

		var stderr bytes.Buffer
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "bad-repo", Digests: []string{validDigest}, TrustedRootPool: ca.pool}, &stderr); rc != 2 {
			t.Errorf("bad repo rc=%d, want 2", rc)
		}
		if rc := CheckAttestations(context.Background(), AttestationConfig{Repo: "o/r", Digests: []string{"sha256:short"}, TrustedRootPool: ca.pool}, &stderr); rc != 2 {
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
		trJSON, _ := json.Marshal(map[string]any{
			"certificateAuthorities": []map[string]any{
				{
					"certChain": map[string]any{
						"certificates": []map[string]any{
							{"rawBytes": base64.StdEncoding.EncodeToString(ca.rootDER)},
						},
					},
				},
			},
		})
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

	t.Run("PEM root certificate format", func(t *testing.T) {
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.rootDER})
		path := filepath.Join(t.TempDir(), "root.pem")
		if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		roots, _, err := resolveTrustedRootPools(context.Background(), AttestationConfig{TrustedRootFile: path})
		if err != nil || roots == nil {
			t.Fatalf("resolveTrustedRootPools PEM err=%v, roots=%v", err, roots)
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
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + ociDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: ociDigest})))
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
			TrustedRootPool: ca.pool,
			Client:          apiSrv.Client(),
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
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			APIBaseURL:      apiSrv.URL,
			TrustedRootPool: ca.pool,
			Client:          apiSrv.Client(),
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
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: amd64Digest})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: arm64Digest})))
			case "/repos/GroepOnline/Smart-load-orchestra/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{subjectDigest: sumsDigest})))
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
			TrustedRootPool: ca.pool,
			Client:          apiSrv.Client(),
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
			Repo:            "GroepOnline/Smart-load-orchestra",
			Tag:             "v0.2.0-m4",
			Owner:           "groeponline",
			ImageVersion:    "0.2.0-m4",
			APIBaseURL:      apiSrv.URL,
			GHCRBaseURL:     ghcrSrv.URL,
			TrustedRootPool: ca.pool,
			Client:          apiSrv.Client(),
		}, &stderr)
		if rc != 2 {
			t.Fatalf("rc=%d, want 2 (stderr=%s)", rc, stderr.String())
		}
	})
}
