package main

import (
	"fmt"
	"regexp"
	"strings"
)

type secretRule struct {
	re    *regexp.Regexp
	label string
}

var (
	secretRules = []secretRule{
		{regexp.MustCompile(`tskey-[A-Za-z0-9-]{6,}`), "tailscale key (tskey-)"},
		{regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{20,}`), "github token (gh?_)"},
		{regexp.MustCompile(`\b` + `cgat` + `_[A-Za-z0-9_-]{16,}`), "chefgroep agent token (cgat_)"},
		{regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{16,}`), "api key (sk-)"},
		{regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`), "aws access key (AKIA)"},
		{regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:[^@\s]+@`), "DSN with credentials"},
	}
	urlRE         = regexp.MustCompile(`https?://\S+`)
	blobRE        = regexp.MustCompile(`[A-Za-z0-9+/=]{41,}`)
	hexEvidenceRE = regexp.MustCompile(`^[0-9a-f]{7,64}$`)
	weakEvidence  = map[string]bool{
		"": true, "none": true, "n/a": true, "na": true, "todo": true, "-": true, "tbd": true,
	}
)

func scanSecrets(text string) []string {
	var findings []string
	for _, rule := range secretRules {
		if rule.re.MatchString(text) {
			findings = append(findings, rule.label)
		}
	}
	stripped := urlRE.ReplaceAllString(text, " ")
	for _, blob := range blobRE.FindAllString(stripped, -1) {
		if hexEvidenceRE.MatchString(blob) {
			continue
		}
		findings = append(findings, "long secret-like blob")
		break
	}
	return findings
}

func checkSecrets(parts ...string) error {
	findings := scanSecrets(strings.Join(parts, "\n"))
	if len(findings) > 0 {
		return fmt.Errorf("cloud-agent-learn: refused, input looks like it contains secrets: %s", strings.Join(findings, "; "))
	}
	return nil
}

func isWeakEvidence(ev string) bool {
	return weakEvidence[strings.ToLower(ev)] || len(ev) < 6
}
