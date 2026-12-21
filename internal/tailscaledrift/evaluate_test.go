package tailscaledrift

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/insight"
)

func boolPtr(v bool) *bool { return &v }

func TestEvaluateAllFourChecksAndInsightCompatibility(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	devices := []Device{
		// Tagged server expiring within 60 days + online update available.
		{
			ID: "1", Hostname: "chefgroep-1", Name: "chefgroep-1.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: true,
			KeyExpiryDisabled: boolPtr(false), Expires: "2027-01-28T00:00:00Z",
			ClientVersion: "1.90.0", Tags: []string{"tag:ci-worker"},
		},
		// Base host for chefgroep duplicate check (healthy otherwise).
		{
			ID: "2", Hostname: "chefgroep", Name: "chefgroep.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(true), ClientVersion: "1.94.0",
			Tags: []string{"tag:ci-worker"},
		},
		// Exact duplicate hostname "aperture" + key expiry disabled=false beyond 60d.
		{
			ID: "3", Hostname: "aperture", Name: "aperture.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(false), Expires: "2027-03-11T04:50:18Z",
			ClientVersion: "1.107.0", Tags: []string{"tag:overwatch"},
		},
		{
			ID: "4", Hostname: "aperture", Name: "aperture-1.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(false), UpdateAvailable: true, // offline update must NOT count
			KeyExpiryDisabled: boolPtr(true), ClientVersion: "1.107.0",
		},
		// Distinct numbered servers must NOT be flagged as duplicates.
		{
			ID: "5", Hostname: "bc-scan-1", Name: "bc-scan-1.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(true),
		},
		{
			ID: "6", Hostname: "bc-scan-2", Name: "bc-scan-2.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(true),
		},
		// Personal laptop (untagged macOS) with keyExpiryDisabled=false must NOT be flagged.
		{
			ID: "7", Hostname: "joep-macbook", Name: "joep-macbook.tail86a8f2.ts.net",
			OS: "macOS", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(false), Expires: "2027-01-10T00:00:00Z",
		},
		// Retired offline node still registered.
		{
			ID: "8", Hostname: "joep-ubuntu-retired", Name: "joep-ubuntu-retired.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(false), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(true), LastSeen: "2026-12-14T00:00:00Z",
		},
	}

	desired := []byte(`{"grants":[{"src":["tag:ops"],"dst":["jan"],"ip":["tcp:22"]}]}`)
	livePolicy := &PolicyResponse{
		Policy: `{"grants":[{"src":["tag:ops"],"dst":["joep-ubuntu-retired"],"ip":["tcp:22"]}]}`,
		ETag:   `"live-etag-2"`,
	}
	plan := &Plan{
		Contract:     "tailscale-plan-v1",
		Origin:       "https://auth.example.test",
		ETag:         `"old-etag-1"`,
		PolicyDigest: sha256Hex(desired),
	}

	report := Evaluate(devices, livePolicy, EvaluateOptions{
		Now:              now,
		Origin:           "https://auth.example.test",
		Target:           "tail86a8f2.ts.net",
		DesiredPolicy:    desired,
		HasDesiredPolicy: true,
		Plan:             plan,
		ExpiryWarnDays:   60,
	})

	if report.Status != "firing" {
		t.Fatalf("report.Status = %q; want firing", report.Status)
	}
	if report.Summary.TotalDevices != 8 || report.Summary.OnlineDevices != 6 {
		t.Fatalf("unexpected device counts: %+v", report.Summary)
	}
	if report.Summary.UpdateAvailableOnline != 1 {
		t.Errorf("UpdateAvailableOnline = %d; want 1", report.Summary.UpdateAvailableOnline)
	}
	if report.Summary.KeyExpiryEnabledServers != 2 {
		t.Errorf("KeyExpiryEnabledServers = %d; want 2 (chefgroep-1 + aperture, excluding macbook)", report.Summary.KeyExpiryEnabledServers)
	}
	if report.Summary.DuplicateHostnameGroups != 2 {
		t.Errorf("DuplicateHostnameGroups = %d; want 2 (aperture + chefgroep, excluding bc-scan-1/2)", report.Summary.DuplicateHostnameGroups)
	}
	if report.Summary.RetiredNodes != 1 {
		t.Errorf("RetiredNodes = %d; want 1", report.Summary.RetiredNodes)
	}
	if !report.Summary.PolicyByteDrift || !report.Summary.PolicyETagDrift {
		t.Errorf("expected both PolicyByteDrift and PolicyETagDrift: %+v", report.Policy)
	}
	if report.Policy.RetiredReferences != 1 {
		t.Errorf("RetiredReferences = %d; want 1", report.Policy.RetiredReferences)
	}

	// Verify critical severity for chefgroep-1 expiring within 60 days.
	var foundCritical bool
	for _, f := range report.Findings {
		if f.Category == CategoryKeyExpiryEnabled && f.Hostname == "chefgroep-1" && f.Severity == "critical" {
			foundCritical = true
		}
	}
	if !foundCritical {
		t.Errorf("expected critical finding for chefgroep-1 key expiry: %+v", report.Findings)
	}

	// Verify report JSON feeds directly into chef-cli insight (SourceAuto).
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal report: %v", err)
	}
	events, err := insight.Parse(insight.SourceAuto, raw)
	if err != nil {
		t.Fatalf("insight.Parse(SourceAuto) failed: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("insight events = %d; want 4 (one per drift signal)", len(events))
	}
	insights, err := insight.Build(events)
	if err != nil {
		t.Fatalf("insight.Build failed: %v", err)
	}
	if len(insights) != 4 {
		t.Fatalf("insights = %d; want 4", len(insights))
	}
}

func TestEvaluateCleanFleetResolved(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	desired := []byte(`{"grants":[]}`)
	devices := []Device{
		{
			ID: "1", Hostname: "jan", Name: "jan.tail86a8f2.ts.net",
			OS: "linux", Online: boolPtr(true), UpdateAvailable: false,
			KeyExpiryDisabled: boolPtr(true), Tags: []string{"tag:prod"},
		},
	}
	livePolicy := &PolicyResponse{Policy: string(desired), ETag: `"v1"`}
	plan := &Plan{Contract: "tailscale-plan-v1", ETag: `"v1"`, PolicyDigest: sha256Hex(desired)}

	report := Evaluate(devices, livePolicy, EvaluateOptions{
		Now:              now,
		DesiredPolicy:    desired,
		HasDesiredPolicy: true,
		Plan:             plan,
	})
	if report.Status != "resolved" || report.Summary.TotalFindings != 0 || len(report.Alerts) != 0 {
		t.Fatalf("expected clean resolved report, got %+v", report)
	}
	if report.Summary.HygienePassRatePct != 100 || report.Summary.OnlineUpdateCurrencyPct != 100 {
		t.Errorf("expected 100%% pass/currency rates, got %+v", report.Summary)
	}

	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal clean report: %v", err)
	}
	events, err := insight.Parse(insight.SourceAuto, raw)
	if err != nil {
		t.Fatalf("insight.Parse(SourceAuto) on clean report failed: %v", err)
	}
	if len(events) != 0 {
		t.Fatalf("expected 0 insight events on clean report, got %d", len(events))
	}
}
