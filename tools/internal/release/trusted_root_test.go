package release

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type testIntermediateCA struct {
	rootCert  *x509.Certificate
	rootDER   []byte
	interCert *x509.Certificate
	interKey  *ecdsa.PrivateKey
	interDER  []byte
}

func newTestIntermediateCA(t *testing.T, cnPrefix string) *testIntermediateCA {
	t.Helper()
	now := time.Now().UTC()

	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate root key: %v", err)
	}
	rootTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: cnPrefix + " Root CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	rootDER, err := x509.CreateCertificate(rand.Reader, rootTmpl, rootTmpl, &rootKey.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("create root cert: %v", err)
	}
	rootCert, err := x509.ParseCertificate(rootDER)
	if err != nil {
		t.Fatalf("parse root cert: %v", err)
	}

	interKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate intermediate key: %v", err)
	}
	interTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: cnPrefix + " Intermediate CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(12 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	interDER, err := x509.CreateCertificate(rand.Reader, interTmpl, rootCert, &interKey.PublicKey, rootKey)
	if err != nil {
		t.Fatalf("create intermediate cert: %v", err)
	}
	interCert, err := x509.ParseCertificate(interDER)
	if err != nil {
		t.Fatalf("parse intermediate cert: %v", err)
	}

	return &testIntermediateCA{
		rootCert:  rootCert,
		rootDER:   rootDER,
		interCert: interCert,
		interKey:  interKey,
		interDER:  interDER,
	}
}

func (ca *testIntermediateCA) asBundleSigner() *testAttestationCA {
	return &testAttestationCA{
		rootCert: ca.interCert,
		rootKey:  ca.interKey,
		rootDER:  ca.interDER,
	}
}

func marshalSigstoreTrustedRootObject(t *testing.T, uri string, chains ...[][]byte) []byte {
	t.Helper()
	cas := make([]map[string]any, 0, len(chains))
	for _, chain := range chains {
		certs := make([]map[string]any, 0, len(chain))
		for _, der := range chain {
			certs = append(certs, map[string]any{
				"rawBytes": base64.StdEncoding.EncodeToString(der),
			})
		}
		cas = append(cas, map[string]any{
			"subject": map[string]any{"organization": "sigstore.dev", "commonName": "sigstore"},
			"uri":     uri,
			"certChain": map[string]any{
				"certificates": certs,
			},
			"validFor": map[string]any{
				"start": "2022-04-14T22:01:08Z",
			},
		})
	}
	doc := map[string]any{
		"mediaType":              "application/vnd.dev.sigstore.trustedroot+json;version=0.1",
		"tlogs":                  []map[string]any{},
		"certificateAuthorities": cas,
		"ctlogs":                 []map[string]any{},
		"timestampAuthorities":   []map[string]any{},
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal trusted root object: %v", err)
	}
	return raw
}

func TestParseTrustedRootMaterialMultiObjectJSONL(t *testing.T) {
	t.Parallel()

	publicGoodCA := newTestIntermediateCA(t, "Sigstore Public Good")
	githubPrivateCA := newTestIntermediateCA(t, "GitHub Private Sigstore")
	untrustedCA := newTestIntermediateCA(t, "Untrusted Attacker")

	line1 := marshalSigstoreTrustedRootObject(
		t,
		"https://fulcio.sigstore.dev",
		[][]byte{publicGoodCA.interDER, publicGoodCA.rootDER},
	)
	line2 := marshalSigstoreTrustedRootObject(
		t,
		"https://fulcio.githubapp.com",
		[][]byte{githubPrivateCA.interDER, githubPrivateCA.rootDER},
	)
	jsonlPayload := append(append(append([]byte{}, line1...), '\n'), append(line2, '\n')...)

	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	verifyWithPayload := func(t *testing.T, trustedRootBytes []byte, signer *testIntermediateCA, wantRC int) {
		t.Helper()
		trPath := filepath.Join(t.TempDir(), "trusted_root.jsonl")
		if err := os.WriteFile(trPath, trustedRootBytes, 0o600); err != nil {
			t.Fatalf("write trusted root file: %v", err)
		}
		bundleJSON := signer.asBundleSigner().makeBundleJSON(t, bundleFixtureOpts{subjectDigest: validDigest})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(bundleJSON))
		}))
		defer srv.Close()

		var stderr bytes.Buffer
		rc := CheckAttestations(context.Background(), AttestationConfig{
			Repo:            "GroepOnline/Smart-load-orchestra",
			Digests:         []string{validDigest},
			APIBaseURL:      srv.URL,
			TrustedRootFile: trPath,
			Client:          srv.Client(),
		}, &stderr)
		if rc != wantRC {
			t.Fatalf("CheckAttestations rc=%d, want %d (stderr=%s)", rc, wantRC, stderr.String())
		}
	}

	t.Run("verifies bundle signed by first JSONL trusted root (Public Good)", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, publicGoodCA, 0)
	})

	t.Run("verifies bundle signed by second JSONL trusted root (GitHub private)", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, githubPrivateCA, 0)
	})

	t.Run("rejects bundle signed by untrusted CA not in JSONL trusted roots", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, untrustedCA, 1)
	})

	t.Run("handles UTF-8 BOM, CRLF, blank lines, and pretty-printed multi-object JSON stream", func(t *testing.T) {
		var pretty1, pretty2 bytes.Buffer
		if err := json.Indent(&pretty1, line1, "", "  "); err != nil {
			t.Fatalf("indent line1: %v", err)
		}
		if err := json.Indent(&pretty2, line2, "", "  "); err != nil {
			t.Fatalf("indent line2: %v", err)
		}
		stream := append([]byte{0xEF, 0xBB, 0xBF}, pretty1.Bytes()...)
		stream = append(stream, "\r\n\r\n"...)
		stream = append(stream, pretty2.Bytes()...)
		stream = append(stream, "\r\n"...)
		verifyWithPayload(t, stream, githubPrivateCA, 0)
	})

	t.Run("handles JSON array of TrustedRoot objects", func(t *testing.T) {
		arr := append([]byte{'['}, line1...)
		arr = append(arr, ',')
		arr = append(arr, line2...)
		arr = append(arr, ']')
		verifyWithPayload(t, arr, githubPrivateCA, 0)
	})

	t.Run("handles JSONL with an empty certificateAuthorities object followed by a populated one", func(t *testing.T) {
		emptyDoc := []byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1","certificateAuthorities":[]}`)
		combined := append(append(emptyDoc, '\n'), line2...)
		verifyWithPayload(t, combined, githubPrivateCA, 0)
	})
}

func TestParseTrustedRootMaterialErrors(t *testing.T) {
	t.Parallel()

	ca := newTestAttestationCA(t)
	validLine := marshalSigstoreTrustedRootObject(t, "https://fulcio.sigstore.dev", [][]byte{ca.rootDER})

	cases := []struct {
		name    string
		input   []byte
		wantErr string
	}{
		{
			name:    "empty input",
			input:   []byte("   \n\t "),
			wantErr: "trusted root material contains no valid Sigstore JSON or PEM certificates",
		},
		{
			name:    "valid JSONL object followed by malformed trailing data fails closed",
			input:   append(append([]byte{}, validLine...), []byte("\n{corrupt")...),
			wantErr: "trusted root material contains no valid Sigstore JSON or PEM certificates",
		},
		{
			name:    "malformed JSON array fails closed",
			input:   []byte(`[{"certificateAuthorities": [}`),
			wantErr: "trusted root material contains no valid Sigstore JSON or PEM certificates",
		},
		{
			name:    "JSON without certificateAuthorities",
			input:   []byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1"}`),
			wantErr: "trusted root JSON has no certificateAuthorities",
		},
		{
			name:    "JSON with empty certChain and unparseable certs",
			input:   []byte(`{"certificateAuthorities":[{"certChain":{"certificates":[]}},{"certChain":{"certificates":[{"rawBytes":"%%%"},{"rawBytes":"bm90LWRlcg=="}]}}]}`),
			wantErr: "trusted root JSON contained no parseable root certificates",
		},
		{
			name:    "non-CERTIFICATE PEM block only",
			input:   pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("dummy")}),
			wantErr: "trusted root material contains no valid Sigstore JSON or PEM certificates",
		},
		{
			name:    "corrupt PEM CERTIFICATE block",
			input:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not-valid-der")}),
			wantErr: "parse PEM certificate",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			roots, intermediates, err := parseTrustedRootMaterial(tc.input)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil (roots=%v, intermediates=%v)", tc.wantErr, roots, intermediates)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestLoadTrustedRootFromGHJSONL(t *testing.T) {
	publicGoodCA := newTestIntermediateCA(t, "Sigstore Public Good")
	githubPrivateCA := newTestIntermediateCA(t, "GitHub Private Sigstore")

	line1 := marshalSigstoreTrustedRootObject(
		t,
		"https://fulcio.sigstore.dev",
		[][]byte{publicGoodCA.interDER, publicGoodCA.rootDER},
	)
	line2 := marshalSigstoreTrustedRootObject(
		t,
		"https://fulcio.githubapp.com",
		[][]byte{githubPrivateCA.interDER, githubPrivateCA.rootDER},
	)

	binDir := t.TempDir()
	fixturePath := filepath.Join(binDir, "trusted_root.jsonl")
	jsonl := append(append(append([]byte{}, line1...), '\n'), append(line2, '\n')...)
	if err := os.WriteFile(fixturePath, jsonl, 0o600); err != nil {
		t.Fatalf("write fixture: %v", err)
	}

	ghStub := filepath.Join(binDir, "gh")
	script := "#!/bin/sh\nif [ \"$1\" = \"attestation\" ] && [ \"$2\" = \"trusted-root\" ]; then\n  cat \"" + fixturePath + "\"\n  exit 0\nfi\necho \"unexpected args: $*\" >&2\nexit 1\n"
	if err := os.WriteFile(ghStub, []byte(script), 0o700); err != nil {
		t.Fatalf("write gh stub: %v", err)
	}

	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	const validDigest = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	bundleJSON := githubPrivateCA.asBundleSigner().makeBundleJSON(t, bundleFixtureOpts{subjectDigest: validDigest})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(bundleJSON))
	}))
	defer srv.Close()

	var stderr bytes.Buffer
	rc := CheckAttestations(context.Background(), AttestationConfig{
		Repo:       "GroepOnline/Smart-load-orchestra",
		Digests:    []string{validDigest},
		APIBaseURL: srv.URL,
		Client:     srv.Client(),
	}, &stderr)
	if rc != 0 {
		t.Fatalf("CheckAttestations via gh attestation trusted-root JSONL rc=%d, want 0 (stderr=%s)", rc, stderr.String())
	}

	// Verify non-zero gh exit propagates stderr cleanly.
	failScript := "#!/bin/sh\necho \"TUF network failure\" >&2\nexit 1\n"
	if err := os.WriteFile(ghStub, []byte(failScript), 0o700); err != nil {
		t.Fatalf("write failing gh stub: %v", err)
	}
	if _, _, err := loadTrustedRootFromGH(context.Background()); err == nil || !strings.Contains(err.Error(), "TUF network failure") {
		t.Fatalf("expected gh stderr error, got %v", err)
	}
}
