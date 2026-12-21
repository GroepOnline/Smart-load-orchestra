package tailscaledrift

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	// CategoryUpdateAvailable flags online managed nodes with pending client updates.
	CategoryUpdateAvailable = "update_available"
	// CategoryKeyExpiryEnabled flags persistent server nodes without key expiry disabled.
	CategoryKeyExpiryEnabled = "key_expiry_enabled"
	// CategoryDuplicateHost flags duplicate device registrations sharing a hostname.
	CategoryDuplicateHost = "duplicate_hostname"
	// CategoryRetiredNode flags retired devices still registered in the tailnet.
	CategoryRetiredNode = "retired_node"
	// CategoryPolicyDrift flags byte, ETag, or retired-host drift in the live ACL policy.
	CategoryPolicyDrift = "policy_drift"

	defaultExpiryWarnDays = 60
)

// EvaluateOptions configures drift evaluation thresholds and reference files.
type EvaluateOptions struct {
	Now              time.Time
	Origin           string
	Target           string
	DesiredPolicy    []byte
	HasDesiredPolicy bool
	Plan             *Plan
	ExpiryWarnDays   int
	RetiredHosts     []string
}

// Evaluate runs all four Tailscale hygiene checks (online client updates,
// server key expiry, duplicate/retired nodes, and ACL policy byte/ETag drift)
// and returns a structured, insight-compatible Report.
func Evaluate(devices []Device, policy *PolicyResponse, opts EvaluateOptions) Report {
	now := opts.Now.UTC()
	warnDays := opts.ExpiryWarnDays
	if warnDays <= 0 {
		warnDays = defaultExpiryWarnDays
	}

	var findings []Finding
	failingDevices := map[string]bool{}

	onlineCount, updateDrift := checkUpdates(devices, &findings, failingDevices)
	keyExpiryDrift := checkKeyExpiry(devices, now, warnDays, &findings, failingDevices)
	dupGroups, retiredCount, retiredHosts := checkDuplicatesAndRetired(devices, opts.RetiredHosts, &findings, failingDevices)
	policyStatus := checkPolicyDrift(policy, opts, retiredHosts, &findings)

	passingDevices := len(devices) - len(failingDevices)
	if passingDevices < 0 {
		passingDevices = 0
	}
	upToDateOnline := onlineCount - updateDrift
	if upToDateOnline < 0 {
		upToDateOnline = 0
	}

	sortFindings(findings)
	summary := Summary{
		TotalDevices:            len(devices),
		OnlineDevices:           onlineCount,
		UpToDateOnline:          upToDateOnline,
		OnlineUpdateCurrencyPct: percent(upToDateOnline, onlineCount),
		UpdateAvailableOnline:   updateDrift,
		KeyExpiryEnabledServers: keyExpiryDrift,
		DuplicateHostnameGroups: dupGroups,
		RetiredNodes:            retiredCount,
		PolicyByteDrift:         policyStatus.ByteDrift,
		PolicyETagDrift:         policyStatus.ETagDrift,
		TotalFindings:           len(findings),
		HygienePassingDevices:   passingDevices,
		HygienePassRatePct:      percent(passingDevices, len(devices)),
	}

	return buildReport(now, opts.Origin, opts.Target, summary, policyStatus, findings)
}

func checkUpdates(devices []Device, findings *[]Finding, failing map[string]bool) (onlineCount, driftCount int) {
	for _, dev := range devices {
		if !dev.IsOnline() {
			continue
		}
		onlineCount++
		if !dev.UpdateAvailable {
			continue
		}
		driftCount++
		markFailing(dev, failing)
		host := dev.EffectiveHostname()
		*findings = append(*findings, Finding{
			Category: CategoryUpdateAvailable,
			Severity: "warning",
			Signal:   "TailscaleUpdateDrift",
			NodeID:   dev.EffectiveID(),
			Hostname: host,
			Name:     dev.Name,
			Message:  fmt.Sprintf("online node %q (%s) has a pending Tailscale client update", host, dev.ClientVersion),
			Details: map[string]string{
				"client_version": dev.ClientVersion,
				"os":             dev.OS,
				"online":         "true",
			},
		})
	}
	return onlineCount, driftCount
}

func checkKeyExpiry(devices []Device, now time.Time, warnDays int, findings *[]Finding, failing map[string]bool) int {
	driftCount := 0
	warnCutoff := now.Add(time.Duration(warnDays) * 24 * time.Hour)
	for _, dev := range devices {
		if !isPersistentServer(dev) {
			continue
		}
		if dev.KeyExpiryDisabled == nil || *dev.KeyExpiryDisabled {
			continue
		}
		driftCount++
		markFailing(dev, failing)
		host := dev.EffectiveHostname()
		severity := "error"
		if exp, ok := parseExpiry(dev.Expires); ok && !now.IsZero() && !exp.After(warnCutoff) {
			severity = "critical"
		}
		details := map[string]string{
			"os":                  dev.OS,
			"key_expiry_disabled": "false",
			"tagged":              strconv.FormatBool(len(dev.Tags) > 0),
		}
		if dev.Expires != "" {
			details["expires"] = dev.Expires
		}
		if len(dev.Tags) > 0 {
			details["tags"] = strings.Join(dev.Tags, ",")
		}
		*findings = append(*findings, Finding{
			Category: CategoryKeyExpiryEnabled,
			Severity: severity,
			Signal:   "TailscaleKeyExpiryDrift",
			NodeID:   dev.EffectiveID(),
			Hostname: host,
			Name:     dev.Name,
			Message:  fmt.Sprintf("persistent server %q has keyExpiryDisabled=false (expires %s)", host, nonEmptyOr(dev.Expires, "unknown")),
			Details:  details,
		})
	}
	return driftCount
}

// isPersistentServer identifies tagged nodes and untagged Linux servers.
// Personal laptops and mobile devices (untagged macOS/Windows/iOS/Android) are
// excluded so key expiry stays enforced on personal endpoints.
func isPersistentServer(dev Device) bool {
	if len(dev.Tags) > 0 {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(dev.OS), "linux")
}

func checkDuplicatesAndRetired(devices []Device, extraRetired []string, findings *[]Finding, failing map[string]bool) (dupGroups, retiredCount int, retiredHosts []string) {
	retiredSet := map[string]bool{}
	for _, host := range extraRetired {
		if trimmed := strings.ToLower(strings.TrimSpace(host)); trimmed != "" {
			retiredSet[trimmed] = true
		}
	}

	seenRetiredHost := map[string]bool{}
	exactHosts := map[string]bool{}
	for _, dev := range devices {
		host := strings.ToLower(dev.EffectiveHostname())
		if host != "" {
			exactHosts[host] = true
		}
		if isRetiredDevice(dev, retiredSet) {
			retiredCount++
			markFailing(dev, failing)
			h := dev.EffectiveHostname()
			if lower := strings.ToLower(h); lower != "" && !seenRetiredHost[lower] {
				seenRetiredHost[lower] = true
				retiredHosts = append(retiredHosts, h)
			}
			*findings = append(*findings, Finding{
				Category: CategoryRetiredNode,
				Severity: "error",
				Signal:   "TailscaleDuplicateOrRetiredNode",
				NodeID:   dev.EffectiveID(),
				Hostname: h,
				Name:     dev.Name,
				Message:  fmt.Sprintf("retired node %q is still registered (online=%t, lastSeen=%s)", h, dev.IsOnline(), nonEmptyOr(dev.LastSeen, "unknown")),
				Details: map[string]string{
					"online":    strconv.FormatBool(dev.IsOnline()),
					"last_seen": dev.LastSeen,
				},
			})
		}
	}

	groups := groupDuplicateHostnames(devices, exactHosts)
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	for _, base := range keys {
		members := groups[base]
		if len(members) < 2 {
			continue
		}
		dupGroups++
		ids := make([]string, 0, len(members))
		for _, dev := range members {
			markFailing(dev, failing)
			ids = append(ids, fmt.Sprintf("%s(online=%t)", dev.EffectiveID(), dev.IsOnline()))
		}
		*findings = append(*findings, Finding{
			Category: CategoryDuplicateHost,
			Severity: "warning",
			Signal:   "TailscaleDuplicateOrRetiredNode",
			Hostname: base,
			Message:  fmt.Sprintf("duplicate hostname group %q has %d registrations: %s", base, len(members), strings.Join(ids, ", ")),
			Details: map[string]string{
				"count":   strconv.Itoa(len(members)),
				"members": strings.Join(ids, ","),
			},
		})
	}
	sort.Strings(retiredHosts)
	return dupGroups, retiredCount, retiredHosts
}

func groupDuplicateHostnames(devices []Device, exactHosts map[string]bool) map[string][]Device {
	groups := map[string][]Device{}
	for _, dev := range devices {
		host := strings.ToLower(dev.EffectiveHostname())
		if host == "" {
			continue
		}
		key := canonicalDuplicateKey(host, exactHosts)
		groups[key] = append(groups[key], dev)
	}
	return groups
}

// canonicalDuplicateKey maps numbered suffix hostnames like "aperture-1" back
// to "aperture" only when the unnumbered base host also exists in the tailnet,
// avoiding false positives on distinct numbered servers such as bc-scan-1/2.
func canonicalDuplicateKey(host string, exactHosts map[string]bool) string {
	idx := strings.LastIndexByte(host, '-')
	if idx <= 0 || idx == len(host)-1 {
		return host
	}
	if _, err := strconv.Atoi(host[idx+1:]); err != nil {
		return host
	}
	base := host[:idx]
	if exactHosts[base] {
		return base
	}
	return host
}

func isRetiredDevice(dev Device, explicit map[string]bool) bool {
	host := strings.ToLower(dev.EffectiveHostname())
	name := strings.ToLower(strings.TrimSpace(dev.Name))
	if explicit[host] || explicit[name] {
		return true
	}
	return strings.Contains(host, "retired") || strings.Contains(name, "retired")
}

func checkPolicyDrift(policy *PolicyResponse, opts EvaluateOptions, retiredHosts []string, findings *[]Finding) PolicyStatus {
	if policy == nil {
		return PolicyStatus{}
	}
	liveDigest := sha256Hex([]byte(policy.Policy))
	status := PolicyStatus{
		Checked:    true,
		LiveETag:   policy.ETag,
		LiveDigest: liveDigest,
	}
	if opts.HasDesiredPolicy {
		status.DesiredDigest = sha256Hex(opts.DesiredPolicy)
		status.ByteDrift = policy.Policy != string(opts.DesiredPolicy)
	}
	if opts.Plan != nil {
		status.PlanETag = opts.Plan.ETag
		status.ETagDrift = opts.Plan.ETag != policy.ETag || (opts.HasDesiredPolicy && opts.Plan.PolicyDigest != status.DesiredDigest)
	}
	for _, host := range retiredHosts {
		if count := strings.Count(policy.Policy, host); count > 0 {
			status.RetiredReferences += count
		}
	}
	if status.ByteDrift || status.ETagDrift || status.RetiredReferences > 0 {
		reasons := policyDriftReasons(status)
		*findings = append(*findings, Finding{
			Category: CategoryPolicyDrift,
			Severity: "error",
			Signal:   "TailscalePolicyDrift",
			Message:  fmt.Sprintf("live Tailscale ACL policy drifted (%s)", strings.Join(reasons, "; ")),
			Details: map[string]string{
				"live_etag":          status.LiveETag,
				"live_digest":        status.LiveDigest,
				"desired_digest":     status.DesiredDigest,
				"plan_etag":          status.PlanETag,
				"retired_references": strconv.Itoa(status.RetiredReferences),
			},
		})
	}
	return status
}

func policyDriftReasons(status PolicyStatus) []string {
	var reasons []string
	if status.ByteDrift {
		reasons = append(reasons, fmt.Sprintf("live digest %s != desired %s", shortDigest(status.LiveDigest), shortDigest(status.DesiredDigest)))
	}
	if status.ETagDrift {
		reasons = append(reasons, fmt.Sprintf("live ETag %s != plan %s", status.LiveETag, status.PlanETag))
	}
	if status.RetiredReferences > 0 {
		reasons = append(reasons, fmt.Sprintf("%d retired host references in live policy", status.RetiredReferences))
	}
	return reasons
}

func markFailing(dev Device, failing map[string]bool) {
	key := dev.EffectiveID()
	if key == "" {
		key = dev.EffectiveHostname()
	}
	if key != "" {
		failing[key] = true
	}
}

func parseExpiry(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return parsed.UTC(), true
		}
	}
	return time.Time{}, false
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func shortDigest(digest string) string {
	if len(digest) > 12 {
		return digest[:12]
	}
	return digest
}

func nonEmptyOr(value, fallback string) string {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		return trimmed
	}
	return fallback
}

func percent(part, total int) float64 {
	if total <= 0 {
		return 100
	}
	return float64(part*1000/total) / 10
}
