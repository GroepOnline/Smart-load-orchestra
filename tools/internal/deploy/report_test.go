package deploy

import (
	"maps"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
)

func TestVerifyStagingReportRejectsMissingProbesAndIdentityMismatch(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()

	valid := RolloutReport{
		SchemaVersion:       RolloutReportSchemaVersion,
		Kind:                RolloutReportKind,
		Environment:         EnvStaging,
		DispatchMode:        DispatchShadow,
		Repository:          m.Repository,
		Tag:                 m.Tag,
		Version:             m.Version,
		TargetSHA:           m.TargetSHA,
		PreviousColor:       ColorBlue,
		ActiveColor:         ColorGreen,
		Images:              m.Images,
		AttestationsChecked: true,
		ZeroDowntimeCutover: true,
		StandbyProbes: []ProbeResult{
			{Name: "chef-server-readyz", URL: "http://127.0.0.1:18801/readyz", StatusCode: http.StatusOK, Passed: true},
		},
		PostCutoverProbes: []ProbeResult{
			{Name: "live-cutover-readyz", URL: "http://127.0.0.1:18799/readyz", StatusCode: http.StatusOK, Passed: true},
		},
	}

	cases := []struct {
		name    string
		mutate  func(*RolloutReport)
		wantErr string
	}{
		{"dry-run flagged even with cutover true", func(r *RolloutReport) { r.DryRun = true }, "dry-run"},
		{"missing standby probes", func(r *RolloutReport) { r.StandbyProbes = nil }, "standby readiness probe"},
		{"missing post-cutover probes", func(r *RolloutReport) { r.PostCutoverProbes = nil }, "post-cutover readiness probe"},
		{"failed standby probe", func(r *RolloutReport) { r.StandbyProbes[0].Passed = false }, "did not pass"},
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
