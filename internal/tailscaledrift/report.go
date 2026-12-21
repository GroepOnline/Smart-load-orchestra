package tailscaledrift

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Report is the machine-readable JSON output emitted by `chef-cli tailscale-drift`.
// It includes Alertmanager v4-compatible `version`, `status`, and `alerts` fields
// so the output can be piped directly into `chef-cli insight`.
type Report struct {
	CheckedAt string       `json:"checked_at"`
	Origin    string       `json:"origin,omitempty"`
	Target    string       `json:"target,omitempty"`
	Summary   Summary      `json:"summary"`
	Policy    PolicyStatus `json:"policy"`
	Findings  []Finding    `json:"findings"`
	Version   string       `json:"version"`
	Status    string       `json:"status"`
	Alerts    []Alert      `json:"alerts"`
}

// Summary holds aggregate fleet and policy hygiene counts.
type Summary struct {
	TotalDevices            int     `json:"total_devices"`
	OnlineDevices           int     `json:"online_devices"`
	UpToDateOnline          int     `json:"up_to_date_online"`
	OnlineUpdateCurrencyPct float64 `json:"online_update_currency_pct"`
	UpdateAvailableOnline   int     `json:"update_available_online"`
	KeyExpiryEnabledServers int     `json:"key_expiry_enabled_servers"`
	DuplicateHostnameGroups int     `json:"duplicate_hostname_groups"`
	RetiredNodes            int     `json:"retired_nodes"`
	PolicyByteDrift         bool    `json:"policy_byte_drift"`
	PolicyETagDrift         bool    `json:"policy_etag_drift"`
	TotalFindings           int     `json:"total_findings"`
	HygienePassingDevices   int     `json:"hygiene_passing_devices"`
	HygienePassRatePct      float64 `json:"hygiene_pass_rate_pct"`
}

// PolicyStatus captures ACL policy comparison results.
type PolicyStatus struct {
	Checked           bool   `json:"checked"`
	LiveETag          string `json:"live_etag,omitempty"`
	LiveDigest        string `json:"live_digest,omitempty"`
	DesiredDigest     string `json:"desired_digest,omitempty"`
	PlanETag          string `json:"plan_etag,omitempty"`
	ByteDrift         bool   `json:"byte_drift"`
	ETagDrift         bool   `json:"etag_drift"`
	RetiredReferences int    `json:"retired_references,omitempty"`
}

// Finding describes one individual drift condition.
type Finding struct {
	Category string            `json:"category"`
	Severity string            `json:"severity"`
	Signal   string            `json:"signal"`
	NodeID   string            `json:"node_id,omitempty"`
	Hostname string            `json:"hostname,omitempty"`
	Name     string            `json:"name,omitempty"`
	Message  string            `json:"message"`
	Details  map[string]string `json:"details,omitempty"`
}

// Alert mirrors the Alertmanager alert envelope consumed by internal/insight.
type Alert struct {
	Status      string            `json:"status"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    string            `json:"startsAt"`
	Fingerprint string            `json:"fingerprint"`
}

func buildReport(now time.Time, origin, target string, summary Summary, policy PolicyStatus, findings []Finding) Report {
	if findings == nil {
		findings = []Finding{}
	}
	checkedAt := ""
	if !now.IsZero() {
		checkedAt = now.UTC().Format(time.RFC3339)
	}
	alerts := buildAlerts(findings, checkedAt, target)
	status := "resolved"
	if len(alerts) > 0 {
		status = "firing"
	}
	return Report{
		CheckedAt: checkedAt,
		Origin:    origin,
		Target:    target,
		Summary:   summary,
		Policy:    policy,
		Findings:  findings,
		Version:   "4",
		Status:    status,
		Alerts:    alerts,
	}
}

func buildAlerts(findings []Finding, startsAt, target string) []Alert {
	if len(findings) == 0 {
		return []Alert{}
	}
	grouped := map[string][]Finding{}
	for _, f := range findings {
		grouped[f.Signal] = append(grouped[f.Signal], f)
	}
	signals := make([]string, 0, len(grouped))
	for sig := range grouped {
		signals = append(signals, sig)
	}
	sort.Strings(signals)

	alerts := make([]Alert, 0, len(signals))
	for _, sig := range signals {
		group := grouped[sig]
		sev := maxSeverity(group)
		messages := make([]string, 0, min(len(group), 10))
		for i, f := range group {
			if i >= 10 {
				break
			}
			messages = append(messages, f.Message)
		}
		desc := strings.Join(messages, "; ")
		if len(group) > 10 {
			desc += fmt.Sprintf(" (+%d more)", len(group)-10)
		}
		component := "node"
		if sig == "TailscalePolicyDrift" {
			component = "control"
		}
		labels := map[string]string{
			"alertname": sig,
			"component": component,
			"severity":  sev,
			"job":       "tailscale-drift-prober",
		}
		if target != "" {
			labels["instance"] = target
		}
		alerts = append(alerts, Alert{
			Status: "firing",
			Labels: labels,
			Annotations: map[string]string{
				"summary":     fmt.Sprintf("%s: %d drift finding(s)", sig, len(group)),
				"description": desc,
				"count":       strconv.Itoa(len(group)),
			},
			StartsAt:    startsAt,
			Fingerprint: "tailscale-drift-" + strings.ToLower(sig),
		})
	}
	return alerts
}

func maxSeverity(findings []Finding) string {
	best := "info"
	bestRank := 0
	for _, f := range findings {
		if r := severityRank(f.Severity); r > bestRank {
			bestRank = r
			best = f.Severity
		}
	}
	return best
}

func severityRank(sev string) int {
	switch strings.ToLower(sev) {
	case "critical":
		return 4
	case "error":
		return 3
	case "warning":
		return 2
	default:
		return 1
	}
}

func sortFindings(findings []Finding) {
	sort.SliceStable(findings, func(i, j int) bool {
		if ri, rj := severityRank(findings[i].Severity), severityRank(findings[j].Severity); ri != rj {
			return ri > rj
		}
		if findings[i].Category != findings[j].Category {
			return findings[i].Category < findings[j].Category
		}
		if findings[i].Hostname != findings[j].Hostname {
			return findings[i].Hostname < findings[j].Hostname
		}
		return findings[i].NodeID < findings[j].NodeID
	})
}
