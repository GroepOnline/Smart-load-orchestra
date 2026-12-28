package release

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseTrustedRootMaterialMultiObjectJSONL(t *testing.T) {
	t.Parallel()

	publicGoodCA := newTestIntermediateCA(t, "Sigstore Public Good")
	githubPrivateCA := newTestIntermediateCA(t, "GitHub Private Sigstore")
	untrustedCA := newTestIntermediateCA(t, "Untrusted Attacker")

	// Simulate real `gh attestation trusted-root`:
	// Document 1 = Public Good Sigstore (Fulcio + Rekor),
	// Document 2 = GitHub Private Sigstore (Fulcio + RFC 3161 TSA, no Rekor).
	line1 := publicGoodCA.trustedRootJSON(t, "https://fulcio.sigstore.dev", true, false)
	line2 := githubPrivateCA.trustedRootJSON(t, "https://fulcio.githubapp.com", false, true)
	jsonlPayload := append(append(append([]byte{}, line1...), '\n'), append(line2, '\n')...)

	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	verifyWithPayload := func(t *testing.T, trustedRootBytes []byte, signer *testAttestationCA, opts bundleFixtureOpts, wantRC int) {
		t.Helper()
		trPath := filepath.Join(t.TempDir(), "trusted_root.jsonl")
		if err := os.WriteFile(trPath, trustedRootBytes, 0o600); err != nil {
			t.Fatalf("write trusted root file: %v", err)
		}
		opts.subjectDigest = validDigest
		bundleJSON := signer.makeBundleJSON(t, opts)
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

	t.Run("verifies bundle signed by first JSONL trusted root (Public Good Rekor)", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, publicGoodCA, bundleFixtureOpts{}, 0)
	})

	t.Run("verifies bundle signed by second JSONL trusted root (GitHub private TSA-only)", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, githubPrivateCA, bundleFixtureOpts{omitTlog: true, includeTSA: true}, 0)
	})

	t.Run("rejects bundle signed by untrusted CA not in JSONL trusted roots", func(t *testing.T) {
		verifyWithPayload(t, jsonlPayload, untrustedCA, bundleFixtureOpts{}, 1)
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
		verifyWithPayload(t, stream, githubPrivateCA, bundleFixtureOpts{omitTlog: true, includeTSA: true}, 0)
	})

	t.Run("handles JSON array of TrustedRoot objects", func(t *testing.T) {
		arr := append([]byte{'['}, line1...)
		arr = append(arr, ',')
		arr = append(arr, line2...)
		arr = append(arr, ']')
		verifyWithPayload(t, arr, githubPrivateCA, bundleFixtureOpts{omitTlog: true, includeTSA: true}, 0)
	})

	t.Run("handles JSONL with an empty certificateAuthorities object followed by a populated one", func(t *testing.T) {
		emptyDoc := []byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1","certificateAuthorities":[]}`)
		combined := append(append(emptyDoc, '\n'), line2...)
		verifyWithPayload(t, combined, githubPrivateCA, bundleFixtureOpts{omitTlog: true, includeTSA: true}, 0)
	})
}

func TestParseTrustedRootMaterialErrors(t *testing.T) {
	t.Parallel()

	ca := newTestAttestationCA(t)
	validLine := ca.trustedRootJSON(t, "https://fulcio.sigstore.dev", true, true)
	caOnlyLine := ca.trustedRootJSON(t, "https://fulcio.sigstore.dev", false, false)

	cases := []struct {
		name    string
		input   []byte
		wantErr string
	}{
		{
			name:    "empty input",
			input:   []byte("   \n\t "),
			wantErr: "trusted root material is empty",
		},
		{
			name:    "bare PEM certificate rejected",
			input:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.rootDER}),
			wantErr: "bare PEM trusted root files are not supported",
		},
		{
			name:    "bare PEM public key rejected",
			input:   pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("dummy")}),
			wantErr: "bare PEM trusted root files are not supported",
		},
		{
			name:    "valid JSONL object followed by malformed trailing data fails closed",
			input:   append(append([]byte{}, validLine...), []byte("\n{corrupt")...),
			wantErr: "decode Sigstore trusted root JSON",
		},
		{
			name:    "malformed JSON array fails closed",
			input:   []byte(`[{"certificateAuthorities": [}`),
			wantErr: "decode Sigstore trusted root JSON",
		},
		{
			name:    "empty JSON array fails closed",
			input:   []byte(`[]`),
			wantErr: "trusted root JSON contains no documents",
		},
		{
			name:    "JSON missing mediaType fails closed",
			input:   []byte(`{"certificateAuthorities":[]}`),
			wantErr: "parse Sigstore trusted root document[0]",
		},
		{
			name:    "JSON without certificateAuthorities fails closed",
			input:   []byte(`{"mediaType":"application/vnd.dev.sigstore.trustedroot+json;version=0.1"}`),
			wantErr: "trusted root JSON has no certificateAuthorities",
		},
		{
			name:    "JSON with CAs but neither Rekor tlogs nor timestampAuthorities fails closed",
			input:   caOnlyLine,
			wantErr: "trusted root JSON has neither Rekor transparency logs nor RFC 3161 timestamp authorities",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tm, err := parseTrustedRootMaterial(tc.input)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil (tm=%v)", tc.wantErr, tm)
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

	line1 := publicGoodCA.trustedRootJSON(t, "https://fulcio.sigstore.dev", true, false)
	line2 := githubPrivateCA.trustedRootJSON(t, "https://fulcio.githubapp.com", false, true)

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
	bundleJSON := githubPrivateCA.makeBundleJSON(t, bundleFixtureOpts{
		subjectDigest: validDigest,
		omitTlog:      true,
		includeTSA:    true,
	})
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
	if _, err := loadTrustedRootFromGH(context.Background()); err == nil || !strings.Contains(err.Error(), "TUF network failure") {
		t.Fatalf("expected gh stderr error, got %v", err)
	}
}
