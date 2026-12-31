package deploy

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// VerifyStagingReportForPromotion independently validates that path contains a
// non-dry-run, attested, zero-downtime staging RolloutReport with passing
// readiness probe evidence and exact release identity matching manifest.
func VerifyStagingReportForPromotion(path string, manifest ImageManifest) error {
	if err := ValidateManifest(manifest); err != nil {
		return fmt.Errorf("invalid release manifest: %w", err)
	}
	staging, err := loadRolloutReport(path)
	if err != nil {
		return fmt.Errorf("load staging verification report: %w", err)
	}
	return validateStagingReport(staging, manifest)
}

// VerifyProductionReport independently validates that path contains a
// non-dry-run, attested, zero-downtime production RolloutReport with
// production_admission=true, passing readiness probe evidence, and exact
// release identity matching manifest.
func VerifyProductionReport(path string, manifest ImageManifest) error {
	if err := ValidateManifest(manifest); err != nil {
		return fmt.Errorf("invalid release manifest: %w", err)
	}
	prod, err := loadRolloutReport(path)
	if err != nil {
		return fmt.Errorf("load production admission report: %w", err)
	}
	return validateProductionReport(prod, manifest)
}

func loadRolloutReport(path string) (RolloutReport, error) {
	if strings.TrimSpace(path) == "" {
		return RolloutReport{}, errors.New("report path is required")
	}
	raw, err := os.ReadFile(path) //nolint:gosec // operator-provided rollout report path
	if err != nil {
		return RolloutReport{}, fmt.Errorf("read %q: %w", path, err)
	}
	var report RolloutReport
	if err := json.Unmarshal(raw, &report); err != nil {
		return RolloutReport{}, fmt.Errorf("decode %q: %w", path, err)
	}
	return report, nil
}

func validateStagingReport(staging RolloutReport, manifest ImageManifest) error {
	if staging.DryRun {
		return errors.New("staging verification report is a dry-run plan and cannot authorize promotion")
	}
	if err := validateLiveReportCore(staging, EnvStaging, manifest); err != nil {
		return fmt.Errorf("staging verification report: %w", err)
	}
	return nil
}

func validateProductionReport(prod RolloutReport, manifest ImageManifest) error {
	if prod.DryRun {
		return errors.New("production report is a dry-run plan and cannot grant production admission")
	}
	if !prod.ProductionAdmission {
		return errors.New("production report has production_admission=false")
	}
	if err := validateLiveReportCore(prod, EnvProduction, manifest); err != nil {
		return fmt.Errorf("production admission report: %w", err)
	}
	return nil
}

func validateLiveReportCore(report RolloutReport, wantEnv string, manifest ImageManifest) error {
	if report.SchemaVersion != RolloutReportSchemaVersion || report.Kind != RolloutReportKind {
		return fmt.Errorf("unexpected report schema (%d, %q)", report.SchemaVersion, report.Kind)
	}
	if report.Environment != wantEnv {
		return fmt.Errorf("environment %q != %q", report.Environment, wantEnv)
	}
	if !report.AttestationsChecked || !report.ZeroDowntimeCutover || report.RolledBack {
		return errors.New("did not pass zero-downtime attested rollout")
	}
	if !isValidColor(report.PreviousColor) || !isValidColor(report.ActiveColor) || report.PreviousColor == report.ActiveColor {
		return fmt.Errorf("invalid blue-green cutover colors %q -> %q", report.PreviousColor, report.ActiveColor)
	}
	if err := validateProbeEvidence(report.StandbyProbes, "standby"); err != nil {
		return err
	}
	if err := validateProbeEvidence(report.PostCutoverProbes, "post-cutover"); err != nil {
		return err
	}
	return validateReportReleaseIdentity(report, manifest)
}

func validateProbeEvidence(probes []ProbeResult, phase string) error {
	if len(probes) == 0 {
		return fmt.Errorf("missing %s readiness probe evidence", phase)
	}
	for _, p := range probes {
		if strings.TrimSpace(p.Name) == "" || strings.TrimSpace(p.URL) == "" {
			return fmt.Errorf("%s probe record missing name or URL", phase)
		}
		if !p.Passed || p.StatusCode != http.StatusOK || strings.TrimSpace(p.Error) != "" {
			return fmt.Errorf("%s probe %q did not pass (status=%d passed=%t err=%q)", phase, p.Name, p.StatusCode, p.Passed, p.Error)
		}
	}
	return nil
}

func validateReportReleaseIdentity(report RolloutReport, manifest ImageManifest) error {
	if report.Repository != manifest.Repository ||
		report.Tag != manifest.Tag ||
		report.Version != manifest.Version ||
		!strings.EqualFold(report.TargetSHA, manifest.TargetSHA) {
		return fmt.Errorf("release identity (%s %s %s @ %s) does not match manifest (%s %s %s @ %s)",
			report.Repository, report.Tag, report.Version, report.TargetSHA,
			manifest.Repository, manifest.Tag, manifest.Version, manifest.TargetSHA)
	}
	for _, svc := range AllServices {
		got := report.Images[svc]
		want := manifest.Images[svc]
		if got.Image != want.Image || got.Digest != want.Digest {
			return fmt.Errorf("digest mismatch for %s: %s != %s", svc, got.PinnedRef(), want.PinnedRef())
		}
	}
	return nil
}

func isValidColor(color string) bool {
	return color == ColorBlue || color == ColorGreen
}

func finalizeReport(cfg RolloutConfig, report RolloutReport) error {
	if cfg.OutputReportPath != "" {
		if err := writeJSONFile(cfg.OutputReportPath, report); err != nil {
			return err
		}
	}
	if cfg.SummaryPath != "" {
		if err := appendMarkdownSummary(cfg.SummaryPath, report); err != nil {
			return err
		}
	}
	return nil
}

func appendMarkdownSummary(path string, r RolloutReport) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "### Smart Load Orchestra Deployment Verification (`%s`)\n\n", r.Environment)
	fmt.Fprintf(&b, "- **Tag / SHA:** `%s` (`%s`)\n", r.Tag, r.TargetSHA)
	fmt.Fprintf(&b, "- **Dispatch mode:** `%s`\n", r.DispatchMode)
	fmt.Fprintf(&b, "- **Dry-run:** `%t`\n", r.DryRun)
	fmt.Fprintf(&b, "- **Blue-green cutover:** `%s` -> `%s` (zero-downtime: `%t`, rolled back: `%t`)\n", r.PreviousColor, r.ActiveColor, r.ZeroDowntimeCutover, r.RolledBack)
	fmt.Fprintf(&b, "- **Production admission:** `%t`\n", r.ProductionAdmission)
	fmt.Fprintf(&b, "- **Attested OCI images:**\n")
	for _, svc := range AllServices {
		ref := r.Images[svc]
		fmt.Fprintf(&b, "  - `%s`: `%s`\n", svc, ref.PinnedRef())
	}
	b.WriteByte('\n')
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // GITHUB_STEP_SUMMARY path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = f.WriteString(b.String())
	return err
}
