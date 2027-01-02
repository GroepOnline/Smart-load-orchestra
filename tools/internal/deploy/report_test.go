package deploy

import (
	"maps"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

func validStagingReportFixture(m ImageManifest, prevColor, activeColor, liveURL string) RolloutReport {
	profile, _ := ProfileForEnvironment(EnvStaging)
	serverPort, relayPort, bridgePort := profile.PortsForColor(activeColor)
	otlpGatewayPort := profile.OTLPGatewayPortForColor(activeColor)
	host := probeAuthority{scheme: "http", hostname: "127.0.0.1"}
	return RolloutReport{
		SchemaVersion:       RolloutReportSchemaVersion,
		Kind:                RolloutReportKind,
		Environment:         EnvStaging,
		DispatchMode:        DispatchShadow,
		Repository:          m.Repository,
		Tag:                 m.Tag,
		Version:             m.Version,
		TargetSHA:           m.TargetSHA,
		PreviousColor:       prevColor,
		ActiveColor:         activeColor,
		Images:              m.Images,
		AttestationsChecked: true,
		ZeroDowntimeCutover: true,
		StandbyProbes: []ProbeResult{
			{Name: probeNameServerReadyz, URL: buildHostPortURL(host, serverPort, probePathReadyz), StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameRelayReadyz, URL: buildHostPortURL(host, relayPort, probePathReadyz), StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameBridgeReadyz, URL: buildHostPortURL(host, bridgePort, probePathReadyz), StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameOTLPGatewayReadyz, URL: buildHostPortURL(host, otlpGatewayPort, probePathReadyz), StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameRunnerHealth, URL: "compose://orchestra-staging-" + activeColor + "/chef-runner", StatusCode: http.StatusOK, Passed: true},
		},
		PostCutoverProbes: []ProbeResult{
			{
				Name:              probeNameLiveCutover,
				URL:               liveURL,
				StatusCode:        http.StatusOK,
				Passed:            true,
				VerifiedColor:     activeColor,
				VerifiedVersion:   m.Version,
				VerifiedTargetSHA: m.TargetSHA,
			},
		},
	}
}

func TestVerifyStagingReportRejectsMissingProbesAndIdentityMismatch(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()
	valid := validStagingReportFixture(m, ColorBlue, ColorGreen, "http://127.0.0.1:18799/readyz")

	validPath := filepath.Join(tmp, "valid_staging.json")
	if err := writeJSONFile(validPath, valid); err != nil {
		t.Fatalf("write valid report: %v", err)
	}
	if err := VerifyStagingReportForPromotion(validPath, m); err != nil {
		t.Fatalf("VerifyStagingReportForPromotion rejected valid 4-service report: %v", err)
	}

	validBlue := validStagingReportFixture(m, ColorGreen, ColorBlue, "https://orchestra-staging.chefgroep.online/readyz")
	validBluePath := filepath.Join(tmp, "valid_staging_blue_https.json")
	if err := writeJSONFile(validBluePath, validBlue); err != nil {
		t.Fatalf("write valid blue report: %v", err)
	}
	if err := VerifyStagingReportForPromotion(validBluePath, m); err != nil {
		t.Fatalf("VerifyStagingReportForPromotion rejected valid blue->HTTPS report: %v", err)
	}

	cases := []struct {
		name    string
		mutate  func(*RolloutReport)
		wantErr string
	}{
		{"dry-run flagged even with cutover true", func(r *RolloutReport) { r.DryRun = true }, "dry-run"},
		{"missing standby probes", func(r *RolloutReport) { r.StandbyProbes = nil }, "standby readiness probe"},
		{"single server probe only", func(r *RolloutReport) { r.StandbyProbes = r.StandbyProbes[:1] }, "expected 5 standby readiness probes"},
		{"duplicate standby probe name", func(r *RolloutReport) { r.StandbyProbes[1] = r.StandbyProbes[0] }, "duplicate standby probe"},
		{"arbitrary standby probe name", func(r *RolloutReport) { r.StandbyProbes[2].Name = "fake-probe" }, "unexpected standby probe name"},
		{"wrong color port on standby server", func(r *RolloutReport) { r.StandbyProbes[0].URL = "http://127.0.0.1:18800/readyz" }, "port \"18800\" != expected 18801"},
		{"wrong color on standby runner", func(r *RolloutReport) { r.StandbyProbes[4].URL = "compose://orchestra-staging-blue/chef-runner" }, "!= expected \"compose://orchestra-staging-green/chef-runner\""},
		{"mismatched host among standby probes", func(r *RolloutReport) { r.StandbyProbes[1].URL = "http://10.0.0.2:18901/readyz" }, "does not match standby host"},
		{"missing post-cutover probes", func(r *RolloutReport) { r.PostCutoverProbes = nil }, "post-cutover readiness probe"},
		{"reused standby URL in post-cutover", func(r *RolloutReport) { r.PostCutoverProbes[0].URL = "http://127.0.0.1:18801/readyz" }, "reuses a standby probe URL"},
		{"other color port in post-cutover", func(r *RolloutReport) { r.PostCutoverProbes[0].URL = "http://127.0.0.1:18800/readyz" }, "must not target a standby/active color port"},
		{"arbitrary host in post-cutover", func(r *RolloutReport) { r.PostCutoverProbes[0].URL = "https://evil.example.com/readyz" }, "must target canonical HTTPS authority"},
		{"wrong env audience in post-cutover", func(r *RolloutReport) { r.PostCutoverProbes[0].URL = "https://orchestra.chefgroep.online/readyz" }, "must target canonical HTTPS authority"},
		{"http scheme on canonical audience", func(r *RolloutReport) {
			r.PostCutoverProbes[0].URL = "http://orchestra-staging.chefgroep.online/readyz"
		}, "must target canonical HTTPS authority"},
		{"different host on live port", func(r *RolloutReport) { r.PostCutoverProbes[0].URL = "http://10.0.0.9:18799/readyz" }, "must target canonical HTTPS authority"},
		{"non-readyz path in post-cutover", func(r *RolloutReport) {
			r.PostCutoverProbes[0].URL = "https://orchestra-staging.chefgroep.online/login"
		}, "exact /readyz path"},
		{"failed standby probe", func(r *RolloutReport) { r.StandbyProbes[0].Passed = false }, "did not pass"},
		{"missing post-cutover verified color", func(r *RolloutReport) { r.PostCutoverProbes[0].VerifiedColor = "" }, "verified_color"},
		{"mismatched post-cutover verified color", func(r *RolloutReport) { r.PostCutoverProbes[0].VerifiedColor = ColorBlue }, "verified_color"},
		{"missing post-cutover verified target SHA", func(r *RolloutReport) { r.PostCutoverProbes[0].VerifiedTargetSHA = "" }, "verified_target_sha"},
		{"mismatched post-cutover verified target SHA", func(r *RolloutReport) { r.PostCutoverProbes[0].VerifiedTargetSHA = strings.Repeat("9", 40) }, "verified_target_sha"},
		{"mismatched tag", func(r *RolloutReport) { r.Tag = "v9.9.9" }, "release identity"},
		{"mismatched target SHA", func(r *RolloutReport) { r.TargetSHA = strings.Repeat("9", 40) }, "release identity"},
		{"mismatched digest", func(r *RolloutReport) {
			imgs := make(map[string]ImageRef, len(r.Images))
			maps.Copy(imgs, r.Images)
			bad := imgs[ServiceServer]
			bad.Digest = "sha256:" + strings.Repeat("0", 64)
			imgs[ServiceServer] = bad
			r.Images = imgs
		}, "digest mismatch"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rep := valid
			rep.StandbyProbes = append([]ProbeResult(nil), valid.StandbyProbes...)
			rep.PostCutoverProbes = append([]ProbeResult(nil), valid.PostCutoverProbes...)
			tc.mutate(&rep)
			p := filepath.Join(tmp, strings.ReplaceAll(tc.name, " ", "_")+".json")
			if err := writeJSONFile(p, rep); err != nil {
				t.Fatalf("write report: %v", err)
			}
			err := VerifyStagingReportForPromotion(p, m)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("VerifyStagingReportForPromotion=%v, want error containing %q", err, tc.wantErr)
			}
		})
	}
}

func validProductionReportFixture(m ImageManifest, mode string) RolloutReport {
	return RolloutReport{
		SchemaVersion:       RolloutReportSchemaVersion,
		Kind:                RolloutReportKind,
		Environment:         EnvProduction,
		DispatchMode:        mode,
		Repository:          m.Repository,
		Tag:                 m.Tag,
		Version:             m.Version,
		TargetSHA:           m.TargetSHA,
		PreviousColor:       ColorGreen,
		ActiveColor:         ColorBlue,
		Images:              m.Images,
		AttestationsChecked: true,
		ZeroDowntimeCutover: true,
		ProductionAdmission: true,
		StandbyProbes: []ProbeResult{
			{Name: probeNameServerReadyz, URL: "http://127.0.0.1:18810/readyz", StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameRelayReadyz, URL: "http://127.0.0.1:18910/readyz", StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameBridgeReadyz, URL: "http://127.0.0.1:19010/readyz", StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameOTLPGatewayReadyz, URL: "http://127.0.0.1:19110/readyz", StatusCode: http.StatusOK, Passed: true},
			{Name: probeNameRunnerHealth, URL: "compose://orchestra-production-blue/chef-runner", StatusCode: http.StatusOK, Passed: true},
		},
		PostCutoverProbes: []ProbeResult{
			{
				Name:              probeNameLiveCutover,
				URL:               "https://orchestra.chefgroep.online/readyz",
				StatusCode:        http.StatusOK,
				Passed:            true,
				VerifiedColor:     ColorBlue,
				VerifiedVersion:   m.Version,
				VerifiedTargetSHA: m.TargetSHA,
			},
		},
	}
}

func TestVerifyProductionReportEnforcesFourServiceAndLiveRoutingProofs(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()

	base := validProductionReportFixture(m, DispatchLive)

	validHTTPSPath := filepath.Join(tmp, "prod_https.json")
	if err := writeJSONFile(validHTTPSPath, base); err != nil {
		t.Fatal(err)
	}
	if err := VerifyProductionReport(validHTTPSPath, m); err != nil {
		t.Fatalf("VerifyProductionReport rejected valid HTTPS report: %v", err)
	}

	localOnly := base
	localOnly.PostCutoverProbes = []ProbeResult{{
		Name:              probeNameLiveCutover,
		URL:               "http://127.0.0.1:18809/readyz",
		StatusCode:        http.StatusOK,
		Passed:            true,
		VerifiedColor:     ColorBlue,
		VerifiedVersion:   m.Version,
		VerifiedTargetSHA: m.TargetSHA,
	}}
	localOnlyPath := filepath.Join(tmp, "prod_local.json")
	if err := writeJSONFile(localOnlyPath, localOnly); err != nil {
		t.Fatal(err)
	}
	if err := VerifyProductionReport(localOnlyPath, m); err == nil || !strings.Contains(err.Error(), "canonical HTTPS authority") {
		t.Fatalf("expected same-host local-only production proof rejection, got %v", err)
	}

	badLive := base
	badLive.PostCutoverProbes = []ProbeResult{{
		Name:              probeNameLiveCutover,
		URL:               "http://127.0.0.1:18811/readyz",
		StatusCode:        http.StatusOK,
		Passed:            true,
		VerifiedColor:     ColorBlue,
		VerifiedVersion:   m.Version,
		VerifiedTargetSHA: m.TargetSHA,
	}}
	badLivePath := filepath.Join(tmp, "prod_color_port.json")
	if err := writeJSONFile(badLivePath, badLive); err != nil {
		t.Fatal(err)
	}
	if err := VerifyProductionReport(badLivePath, m); err == nil || !strings.Contains(err.Error(), "color port") {
		t.Fatalf("expected color port rejection, got %v", err)
	}

	emptyVersion := base
	emptyVersion.PostCutoverProbes = []ProbeResult{{
		Name:              probeNameLiveCutover,
		URL:               "https://orchestra.chefgroep.online/readyz",
		StatusCode:        http.StatusOK,
		Passed:            true,
		VerifiedColor:     ColorBlue,
		VerifiedVersion:   "",
		VerifiedTargetSHA: m.TargetSHA,
	}}
	emptyVersionPath := filepath.Join(tmp, "prod_empty_version.json")
	if err := writeJSONFile(emptyVersionPath, emptyVersion); err != nil {
		t.Fatal(err)
	}
	if err := VerifyProductionReport(emptyVersionPath, m); err == nil || !strings.Contains(err.Error(), "verified_version") {
		t.Fatalf("expected empty verified_version rejection, got %v", err)
	}
}
