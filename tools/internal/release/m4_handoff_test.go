package release

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyAndWriteM4StagingHandoffRetryAndDigestAgreement(t *testing.T) {
	t.Parallel()
	ca := newTestAttestationCA(t)

	const (
		repo          = "GroepOnline/Smart-load-orchestra"
		tag           = "v0.20.0-m4"
		version       = "0.20.0-m4"
		owner         = "groeponline"
		targetSHA     = "2bce5a2e00000000000000000000000000000000"
		amd64Digest   = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64Digest   = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		sumsDigest    = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		ociDigest     = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		otherDigest   = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
		assetBuildURI = "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51964918908/attempts/1"
		ociBuildURI   = "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51964918999/attempts/2"
	)

	newFixtureServers := func(
		t *testing.T,
		plainOCIDigest, vOCIDigest string,
		assetOpts, ociOpts bundleFixtureOpts,
	) (*httptest.Server, *httptest.Server) {
		t.Helper()
		ghAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/repos/" + repo + "/git/ref/tags/" + tag:
				_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + targetSHA + `"}}`))
			case "/repos/" + repo + "/releases/tags/" + tag:
				_, _ = w.Write([]byte(`{
					"tag_name":"` + tag + `",
					"draft":false,
					"assets":[
						{"name":"chef-orchestrator_` + version + `_linux_amd64.tar.gz","digest":"` + amd64Digest + `"},
						{"name":"chef-orchestrator_` + version + `_linux_arm64.tar.gz","digest":"` + arm64Digest + `"},
						{"name":"SHA256SUMS","digest":"` + sumsDigest + `"}
					]
				}`))
			case "/repos/" + repo + "/attestations/" + amd64Digest:
				o := assetOpts
				o.subjectDigest = amd64Digest
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, o)))
			case "/repos/" + repo + "/attestations/" + arm64Digest:
				o := assetOpts
				o.subjectDigest = arm64Digest
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, o)))
			case "/repos/" + repo + "/attestations/" + sumsDigest:
				o := assetOpts
				o.subjectDigest = sumsDigest
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, o)))
			case "/repos/" + repo + "/attestations/" + plainOCIDigest:
				o := ociOpts
				o.subjectDigest = plainOCIDigest
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, o)))
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(ghAPI.Close)

		ghcr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/token":
				_, _ = w.Write([]byte(`{"token":"ghcr-pull-token"}`))
			case "/v2/" + owner + "/chef-relay/manifests/" + version:
				w.Header().Set("Docker-Content-Digest", plainOCIDigest)
				w.WriteHeader(http.StatusOK)
			case "/v2/" + owner + "/chef-relay/manifests/v" + version:
				w.Header().Set("Docker-Content-Digest", vOCIDigest)
				w.WriteHeader(http.StatusOK)
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(ghcr.Close)
		return ghAPI, ghcr
	}

	validAssetOpts := bundleFixtureOpts{
		repo:              repo,
		sourceRef:         "refs/tags/" + tag,
		sourceSHA:         targetSHA,
		invocationID:      assetBuildURI,
		certInvocationURI: assetBuildURI,
	}
	validOCIOpts := bundleFixtureOpts{
		repo:              repo,
		sourceRef:         "refs/tags/" + tag,
		sourceSHA:         targetSHA,
		invocationID:      ociBuildURI,
		certInvocationURI: ociBuildURI,
	}

	t.Run("idempotent_retry_keeps_original_build_separate_from_handoff_run", func(t *testing.T) {
		t.Parallel()
		ghAPI, ghcr := newFixtureServers(t, ociDigest, ociDigest, validAssetOpts, validOCIOpts)
		outPath := filepath.Join(t.TempDir(), "dist-staging", "m4-staging-handoff.json")
		var stderr bytes.Buffer
		rc := VerifyAndWriteM4StagingHandoff(context.Background(), M4StagingHandoffConfig{
			Attestation: AttestationConfig{
				Repo:            repo,
				Tag:             tag,
				Owner:           owner,
				ImageVersion:    version,
				SourceSHA:       targetSHA,
				TrustedMaterial: ca.trusted,
				APIBaseURL:      ghAPI.URL,
				GHCRBaseURL:     ghcr.URL,
				Client:          ghAPI.Client(),
			},
			Version:           version,
			OCIImage:          "ghcr.io/" + owner + "/chef-relay",
			ExpectedOCIDigest: ociDigest,
			ProvenanceMode:    "immutable-tag-ref",
			HandoffRunID:      "60000000001",
			HandoffRunAttempt: "3",
			OutputPath:        outPath,
		}, &stderr)
		if rc != 0 {
			t.Fatalf("expected rc=0 on idempotent retry, got %d; stderr=%s", rc, stderr.String())
		}
		raw, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read handoff file: %v", err)
		}
		var got M4StagingHandoff
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal handoff: %v", err)
		}
		if got.Kind != M4StagingHandoffKind || got.DeliveryStatus != M4StagingDeliveryStatusHandoffOnly || got.ProductionAdmission {
			t.Fatalf("unexpected handoff metadata: %+v", got)
		}
		if got.OCIDigest != ociDigest || got.VerifiedOCIDigest != ociDigest {
			t.Fatalf("unexpected OCI digests: oci=%q verified=%q", got.OCIDigest, got.VerifiedOCIDigest)
		}
		if got.HandoffInvocation.RunID != "60000000001" || got.HandoffInvocation.RunAttempt != "3" {
			t.Fatalf("unexpected handoff_invocation: %+v", got.HandoffInvocation)
		}
		if got.VerifiedBuildInvocations.OCIImage.RunID != "51964918999" ||
			got.VerifiedBuildInvocations.OCIImage.RunAttempt != "2" ||
			got.VerifiedBuildInvocations.OCIImage.InvocationID != ociBuildURI {
			t.Fatalf("unexpected oci_image verified build invocation: %+v", got.VerifiedBuildInvocations.OCIImage)
		}
		if len(got.VerifiedBuildInvocations.ReleaseAssets) != 1 ||
			got.VerifiedBuildInvocations.ReleaseAssets[0].RunID != "51964918908" ||
			got.VerifiedBuildInvocations.ReleaseAssets[0].RunAttempt != "1" {
			t.Fatalf("unexpected release_assets verified build invocations: %+v", got.VerifiedBuildInvocations.ReleaseAssets)
		}
	})

	t.Run("OCI reuse requires the same original run/attempt evidence as handoff", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name           string
			withInvocation bool
			want           int
		}{{"original producer", true, 0}, {"missing original producer", false, 1}} {
			opts := validOCIOpts
			if !tc.withInvocation {
				opts.invocationID = ""
				opts.certInvocationURI = ""
			}
			ghAPI, _ := newFixtureServers(t, ociDigest, ociDigest, validAssetOpts, opts)
			var stderr bytes.Buffer
			cfg := AttestationConfig{Repo: repo, SourceSHA: targetSHA, Digests: []string{ociDigest},
				TrustedMaterial: ca.trusted, APIBaseURL: ghAPI.URL, Client: ghAPI.Client(), RequireInvocation: true}
			rc := CheckAttestations(context.Background(), cfg, &stderr)
			if rc != tc.want {
				t.Fatalf("%s: rc=%d want %d: %s", tc.name, rc, tc.want, stderr.String())
			}
			if !tc.withInvocation && !strings.Contains(stderr.String(), "missing original build invocation identity") {
				t.Fatalf("wrong producer rejection: %s", stderr.String())
			}
		}
	})

	rejectCases := []struct {
		name           string
		plainOCIDigest string
		vOCIDigest     string
		expectedDigest string
		ociOpts        bundleFixtureOpts
		wantErr        string
	}{
		{
			name:           "rejects_oci_digest_disagreement_with_upstream_job",
			plainOCIDigest: ociDigest,
			vOCIDigest:     ociDigest,
			expectedDigest: otherDigest,
			ociOpts:        validOCIOpts,
			wantErr:        "OCI digest mismatch",
		},
		{
			name:           "rejects_disagreeing_ghcr_aliases",
			plainOCIDigest: ociDigest,
			vOCIDigest:     otherDigest,
			expectedDigest: ociDigest,
			ociOpts:        validOCIOpts,
			wantErr:        "GHCR OCI tag aliases disagree",
		},
		{
			name:           "rejects_missing_original_build_invocation_identity",
			plainOCIDigest: ociDigest,
			vOCIDigest:     ociDigest,
			expectedDigest: ociDigest,
			ociOpts: bundleFixtureOpts{
				repo:      repo,
				sourceRef: "refs/tags/" + tag,
				sourceSHA: targetSHA,
			},
			wantErr: "missing original build invocation identity",
		},
		{
			name:           "rejects_conflicting_cert_and_statement_invocation_uri",
			plainOCIDigest: ociDigest,
			vOCIDigest:     ociDigest,
			expectedDigest: ociDigest,
			ociOpts: func() bundleFixtureOpts {
				o := validOCIOpts
				o.certInvocationURI = assetBuildURI
				return o
			}(),
			wantErr: "does not match Fulcio run invocation URI",
		},
	}

	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ghAPI, ghcr := newFixtureServers(t, tc.plainOCIDigest, tc.vOCIDigest, validAssetOpts, tc.ociOpts)
			outPath := filepath.Join(t.TempDir(), "handoff.json")
			var stderr bytes.Buffer
			rc := VerifyAndWriteM4StagingHandoff(context.Background(), M4StagingHandoffConfig{
				Attestation: AttestationConfig{
					Repo:            repo,
					Tag:             tag,
					Owner:           owner,
					ImageVersion:    version,
					SourceSHA:       targetSHA,
					TrustedMaterial: ca.trusted,
					APIBaseURL:      ghAPI.URL,
					GHCRBaseURL:     ghcr.URL,
					Client:          ghAPI.Client(),
				},
				Version:           version,
				OCIImage:          "ghcr.io/" + owner + "/chef-relay",
				ExpectedOCIDigest: tc.expectedDigest,
				ProvenanceMode:    "immutable-tag-ref",
				HandoffRunID:      "60000000001",
				HandoffRunAttempt: "1",
				OutputPath:        outPath,
			}, &stderr)
			if rc != 1 || !strings.Contains(stderr.String(), tc.wantErr) {
				t.Fatalf("case %s: expected rc=1 containing %q, got rc=%d; stderr=%s", tc.name, tc.wantErr, rc, stderr.String())
			}
			if _, err := os.Stat(outPath); !os.IsNotExist(err) {
				t.Fatalf("case %s: handoff JSON must not be written on rejection", tc.name)
			}
		})
	}
}

func TestVerifyAndWriteM4StagingHandoffSplitLegacyReceipts(t *testing.T) {
	t.Parallel()
	ca := newTestAttestationCA(t)

	const (
		repo          = "GroepOnline/Smart-load-orchestra"
		tag           = "v0.19.3-m4"
		version       = "0.19.3-m4"
		owner         = "groeponline"
		targetSHA     = "eaf5adc246c06bc209697830900bddefd67f8a72"
		workflowSHA   = "8b5b26ed311827d2a10b88cadfafe3b9816d0a0b"
		amd64Digest   = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64Digest   = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		sumsDigest    = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		ociDigest     = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		assetBuildURI = "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51964918908/attempts/1"
		ociBuildURI   = "https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51964918999/attempts/2"
	)

	tmpDir := t.TempDir()
	archiveReceiptPath := filepath.Join(tmpDir, TargetSourceReceiptAssetName)
	if err := WriteTargetSourceReceipt(archiveReceiptPath, TargetSourceReceipt{
		Repository:                  repo,
		Tag:                         tag,
		TargetSHA:                   targetSHA,
		WorkflowRef:                 trustedDefaultBranchRef,
		WorkflowSHA:                 workflowSHA,
		RunID:                       "51964918908",
		RunAttempt:                  "1",
		LegacyTagWorkflowIneligible: true,
		Subjects: []TargetSourceReceiptSubject{
			{Name: "chef-orchestrator_" + version + "_linux_amd64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(amd64Digest, "sha256:")}},
			{Name: "chef-orchestrator_" + version + "_linux_arm64.tar.gz", Digest: map[string]string{"sha256": strings.TrimPrefix(arm64Digest, "sha256:")}},
			{Name: "SHA256SUMS", Digest: map[string]string{"sha256": strings.TrimPrefix(sumsDigest, "sha256:")}},
		},
	}); err != nil {
		t.Fatalf("write archive receipt: %v", err)
	}
	archiveReceiptBytes, err := os.ReadFile(archiveReceiptPath)
	if err != nil {
		t.Fatalf("read archive receipt: %v", err)
	}
	archiveSum := sha256.Sum256(archiveReceiptBytes)
	archiveReceiptDigest := "sha256:" + hex.EncodeToString(archiveSum[:])

	ociReceiptPath := filepath.Join(tmpDir, OCITargetSourceReceiptAssetName)
	if err := WriteTargetSourceReceipt(ociReceiptPath, TargetSourceReceipt{
		Repository:                  repo,
		Tag:                         tag,
		TargetSHA:                   targetSHA,
		WorkflowRef:                 trustedDefaultBranchRef,
		WorkflowSHA:                 workflowSHA,
		RunID:                       "51964918999",
		RunAttempt:                  "2",
		LegacyTagWorkflowIneligible: true,
		Subjects: []TargetSourceReceiptSubject{
			{Name: "ghcr.io/" + owner + "/chef-relay", Digest: map[string]string{"sha256": strings.TrimPrefix(ociDigest, "sha256:")}},
		},
	}); err != nil {
		t.Fatalf("write oci receipt: %v", err)
	}
	ociReceiptBytes, err := os.ReadFile(ociReceiptPath)
	if err != nil {
		t.Fatalf("read oci receipt: %v", err)
	}
	ociSum := sha256.Sum256(ociReceiptBytes)
	ociReceiptDigest := "sha256:" + hex.EncodeToString(ociSum[:])

	newServers := func(includeOCIReceipt bool) (*httptest.Server, *httptest.Server) {
		var ghAPI *httptest.Server
		ghAPI = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/repos/" + repo + "/git/ref/tags/" + tag:
				_, _ = w.Write([]byte(`{"object":{"type":"commit","sha":"` + targetSHA + `"}}`))
			case "/repos/" + repo + "/releases/tags/" + tag:
				assets := []githubReleaseAsset{
					{Name: "chef-orchestrator_" + version + "_linux_amd64.tar.gz", Digest: amd64Digest},
					{Name: "chef-orchestrator_" + version + "_linux_arm64.tar.gz", Digest: arm64Digest},
					{Name: "SHA256SUMS", Digest: sumsDigest},
					{Name: TargetSourceReceiptAssetName, URL: ghAPI.URL + "/download/" + TargetSourceReceiptAssetName},
				}
				if includeOCIReceipt {
					assets = append(assets, githubReleaseAsset{
						Name: OCITargetSourceReceiptAssetName,
						URL:  ghAPI.URL + "/download/" + OCITargetSourceReceiptAssetName,
					})
				}
				_ = json.NewEncoder(w).Encode(githubReleaseResponse{TagName: tag, Draft: false, Assets: assets})
			case "/download/" + TargetSourceReceiptAssetName:
				_, _ = w.Write(archiveReceiptBytes)
			case "/download/" + OCITargetSourceReceiptAssetName:
				_, _ = w.Write(ociReceiptBytes)
			case "/repos/" + repo + "/attestations/" + amd64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: amd64Digest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
					invocationID: assetBuildURI, certInvocationURI: assetBuildURI,
				})))
			case "/repos/" + repo + "/attestations/" + arm64Digest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: arm64Digest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
					invocationID: assetBuildURI, certInvocationURI: assetBuildURI,
				})))
			case "/repos/" + repo + "/attestations/" + sumsDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: sumsDigest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
					invocationID: assetBuildURI, certInvocationURI: assetBuildURI,
				})))
			case "/repos/" + repo + "/attestations/" + ociDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: ociDigest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
					invocationID: ociBuildURI, certInvocationURI: ociBuildURI,
				})))
			case "/repos/" + repo + "/attestations/" + archiveReceiptDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: archiveReceiptDigest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
				})))
			case "/repos/" + repo + "/attestations/" + ociReceiptDigest:
				_, _ = w.Write([]byte(ca.makeBundleJSON(t, bundleFixtureOpts{
					repo: repo, subjectDigest: ociReceiptDigest, sourceRef: trustedDefaultBranchRef, sourceSHA: workflowSHA,
				})))
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(ghAPI.Close)

		ghcr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/token" {
				_, _ = w.Write([]byte(`{"token":"ghcr-pull-token"}`))
				return
			}
			w.Header().Set("Docker-Content-Digest", ociDigest)
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(ghcr.Close)
		return ghAPI, ghcr
	}

	t.Run("persisted archive and OCI receipts admit legacy built=false handoff without local receipt files", func(t *testing.T) {
		ghAPI, ghcr := newServers(true)
		outPath := filepath.Join(t.TempDir(), "m4-staging-handoff.json")
		var stderr bytes.Buffer
		rc := VerifyAndWriteM4StagingHandoff(context.Background(), M4StagingHandoffConfig{
			Attestation: AttestationConfig{
				Repo:               repo,
				Tag:                tag,
				Owner:              owner,
				ImageVersion:       version,
				SourceSHA:          targetSHA,
				AllowLegacyReceipt: true,
				TrustedMaterial:    ca.trusted,
				APIBaseURL:         ghAPI.URL,
				GHCRBaseURL:        ghcr.URL,
				Client:             ghAPI.Client(),
			},
			Version:           version,
			OCIImage:          "ghcr.io/" + owner + "/chef-relay",
			ExpectedOCIDigest: ociDigest,
			ProvenanceMode:    "legacy-default-branch-receipt",
			HandoffRunID:      "60000000002",
			HandoffRunAttempt: "1",
			OutputPath:        outPath,
		}, &stderr)
		if rc != 0 {
			t.Fatalf("expected rc=0 with split persisted receipts, got %d (stderr=%s)", rc, stderr.String())
		}
		raw, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read handoff file: %v", err)
		}
		var got M4StagingHandoff
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal handoff: %v", err)
		}
		if got.VerifiedBuildInvocations.OCIImage.InvocationID != ociBuildURI {
			t.Fatalf("unexpected OCI build invocation: %+v", got.VerifiedBuildInvocations.OCIImage)
		}
		if len(got.VerifiedBuildInvocations.ReleaseAssets) != 1 || got.VerifiedBuildInvocations.ReleaseAssets[0].InvocationID != assetBuildURI {
			t.Fatalf("unexpected archive build invocations: %+v", got.VerifiedBuildInvocations.ReleaseAssets)
		}
	})

	t.Run("missing persisted OCI receipt fails closed with exit code 1", func(t *testing.T) {
		ghAPI, ghcr := newServers(false)
		outPath := filepath.Join(t.TempDir(), "m4-staging-handoff.json")
		var stderr bytes.Buffer
		rc := VerifyAndWriteM4StagingHandoff(context.Background(), M4StagingHandoffConfig{
			Attestation: AttestationConfig{
				Repo:               repo,
				Tag:                tag,
				Owner:              owner,
				ImageVersion:       version,
				SourceSHA:          targetSHA,
				AllowLegacyReceipt: true,
				TrustedMaterial:    ca.trusted,
				APIBaseURL:         ghAPI.URL,
				GHCRBaseURL:        ghcr.URL,
				Client:             ghAPI.Client(),
			},
			Version:           version,
			OCIImage:          "ghcr.io/" + owner + "/chef-relay",
			ExpectedOCIDigest: ociDigest,
			ProvenanceMode:    "legacy-default-branch-receipt",
			HandoffRunID:      "60000000002",
			HandoffRunAttempt: "1",
			OutputPath:        outPath,
		}, &stderr)
		if rc != 1 {
			t.Fatalf("expected rc=1 when OCI receipt is absent, got %d (stderr=%s)", rc, stderr.String())
		}
		if !strings.Contains(stderr.String(), "missing verified SLSA provenance attestation(s) for: "+ociDigest) {
			t.Fatalf("expected stderr to report missing OCI digest %s, got: %s", ociDigest, stderr.String())
		}
		if _, err := os.Stat(outPath); !os.IsNotExist(err) {
			t.Fatalf("handoff JSON must not be written when OCI receipt is missing")
		}
	})
}

func TestParseGitHubRunInvocationURIAndValidateM4HandoffConfig(t *testing.T) {
	t.Parallel()
	const repo = "GroepOnline/Smart-load-orchestra"

	runID, attempt, err := parseGitHubRunInvocationURI("https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/51964918908/attempts/1", repo)
	if err != nil || runID != "51964918908" || attempt != "1" {
		t.Fatalf("expected valid parse, got runID=%q attempt=%q err=%v", runID, attempt, err)
	}
	for _, bad := range []string{
		"",
		"https://github.com/OtherOrg/Smart-load-orchestra/actions/runs/1/attempts/1",
		"https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/abc/attempts/1",
		"https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/123",
		"https://github.com/GroepOnline/Smart-load-orchestra/actions/runs/123/attempts/",
	} {
		if _, _, err := parseGitHubRunInvocationURI(bad, repo); err == nil {
			t.Errorf("expected error for invalid invocation URI %q", bad)
		}
	}

	validCfg := M4StagingHandoffConfig{
		Attestation: AttestationConfig{
			Repo:         repo,
			Tag:          "v0.20.0-m4",
			Owner:        "groeponline",
			ImageVersion: "0.20.0-m4",
			SourceSHA:    "2bce5a2e00000000000000000000000000000000",
		},
		Version:           "0.20.0-m4",
		OCIImage:          "ghcr.io/groeponline/chef-relay",
		ExpectedOCIDigest: "sha256:4444444444444444444444444444444444444444444444444444444444444444",
		ProvenanceMode:    "immutable-tag-ref",
		HandoffRunID:      "100",
		HandoffRunAttempt: "1",
		OutputPath:        filepath.Join(t.TempDir(), "handoff.json"),
	}
	var stderr bytes.Buffer
	if _, _, rc := validateM4HandoffConfig(validCfg, &stderr); rc != 0 {
		t.Fatalf("expected valid config rc=0, got %d (%s)", rc, stderr.String())
	}
	for _, mutate := range []func(*M4StagingHandoffConfig){
		func(c *M4StagingHandoffConfig) { c.Attestation.Repo = "bad" },
		func(c *M4StagingHandoffConfig) { c.OutputPath = "" },
		func(c *M4StagingHandoffConfig) { c.HandoffRunID = "not-digits" },
		func(c *M4StagingHandoffConfig) { c.Attestation.SourceSHA = "short" },
		func(c *M4StagingHandoffConfig) { c.ExpectedOCIDigest = "md5:1234" },
	} {
		c := validCfg
		mutate(&c)
		stderr.Reset()
		if _, _, rc := validateM4HandoffConfig(c, &stderr); rc != 2 {
			t.Errorf("expected rc=2 for invalid config, got %d", rc)
		}
	}
}
