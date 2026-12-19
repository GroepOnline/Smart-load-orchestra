package ci03

import (
	"regexp"
	"sort"
	"strings"
)

var (
	secretRE            = regexp.MustCompile(`\$\{\{\s*secrets\.([A-Za-z0-9_]+)`)
	controlMutationRE   = regexp.MustCompile(`(?i)\b(deploy|deployment|release|publish|publication|rollout|reconcile|sync|apply|purge|configure|backup|automerge|notify|label|report|ledger|deliver|record|propose|diagnose|repair|dora|promote|delete|cleanup)\b`)
	migrationRE         = regexp.MustCompile(`(?i)\b(migrate|migration)\b`)
	localDataPlaneRE    = regexp.MustCompile(`(?i)\b(127\.0\.0\.1|localhost)\b`)
	ephemeralBoundaryRE = regexp.MustCompile(`(?i)\b(rootless|disposable|ephemeral|fixture|test)\b`)
	verifyRE            = regexp.MustCompile(`(?i)\b(ci|test|lint|validate|verify|scan|codeql|coverage|smoke|contract|quality|compat|proof|check)\b`)
	githubExprRE        = regexp.MustCompile(`(?s)\$\{\{.*?\}\}`)
	canonicalRepoRE     = regexp.MustCompile(`^GroepOnline/[^/\s]+$`)
	hostCapabilityRE    = regexp.MustCompile(`(?i)\b(docker|podman|buildah|sudo|cosign|sigstore)\b`)
)

// ClassifyInput captures all signals used to classify a CI workload.
type ClassifyInput struct {
	Repo             string
	WorkflowName     string
	JobID            string
	JobName          string
	RunsOn           string
	Secrets          []string
	HasServices      bool
	HasContainer     bool
	Uses             []string
	Runs             []string
	EvidenceText     string
	WritePermissions []string
	HostCapabilities []string
	Artifact         bool
	Cache            bool
}

// WritePermissionScopes extracts write-level GitHub Actions permission scopes.
func WritePermissionScopes(permissions any) []string {
	switch p := permissions.(type) {
	case string:
		if p == "write-all" {
			return []string{"write-all"}
		}
		return []string{}
	case map[string]any:
		var scopes []string
		for scope, level := range p {
			lvl := strings.ToLower(strings.TrimSpace(toString(level)))
			if lvl != "read" && lvl != "none" {
				scopes = append(scopes, scope)
			}
		}
		sort.Strings(scopes)
		if scopes == nil {
			return []string{}
		}
		return scopes
	default:
		return []string{}
	}
}

// HostCapabilityHits detects host/provenance capability tokens in step uses/runs.
func HostCapabilityHits(uses, runs []string) []string {
	hits := make(map[string]struct{})
	for _, list := range [][]string{uses, runs} {
		for _, text := range list {
			for _, m := range hostCapabilityRE.FindAllStringSubmatch(text, -1) {
				hits[strings.ToLower(m[1])] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(hits))
	for h := range hits {
		out = append(out, h)
	}
	sort.Strings(out)
	return out
}

type secretClassRule struct {
	class    string
	prefixes []string
	contains []string
}

var secretClassRules = []secretClassRule{
	{class: "notification-webhook", contains: []string{"WEBHOOK"}},
	{class: "package-publish", contains: []string{"NPM", "PYPI"}},
	{class: "cloud-edge", prefixes: []string{"R2_"}, contains: []string{"CLOUDFLARE"}},
	{class: "ssh-deploy", contains: []string{"SSH", "KNOWN_HOSTS"}},
	{class: "analytics", prefixes: []string{"DD_"}, contains: []string{"POSTHOG", "DATADOG"}},
	{class: "control-plane-automation", contains: []string{"LINEAR", "NOTION", "FACTORY", "CHEF_"}},
	{class: "tailscale-control", prefixes: []string{"TS_"}, contains: []string{"TAILSCALE"}},
	{class: "data-plane", contains: []string{"CLICKHOUSE"}},
}

// SecretClass categorizes a GitHub Actions secret reference name.
func SecretClass(name string) string {
	upper := strings.ToUpper(name)
	if upper == "GITHUB_TOKEN" {
		return "github-actions-token"
	}
	for _, rule := range secretClassRules {
		if matchesRule(upper, rule) {
			return rule.class
		}
	}
	return "external-service"
}

func matchesRule(upper string, rule secretClassRule) bool {
	for _, p := range rule.prefixes {
		if strings.HasPrefix(upper, p) {
			return true
		}
	}
	for _, sub := range rule.contains {
		if strings.Contains(upper, sub) {
			return true
		}
	}
	return false
}

func withoutGitHubExpressions(s string) string {
	return githubExprRE.ReplaceAllString(s, "")
}

// Classify returns the fit class and optional blocking gap for a workload.
func Classify(in ClassifyInput) (string, *string) {
	subject := withoutGitHubExpressions(in.WorkflowName + " " + in.JobID + " " + in.JobName)
	workflowMutating := controlMutationRE.MatchString(in.WorkflowName) || migrationRE.MatchString(in.WorkflowName)
	jobSubject := withoutGitHubExpressions(in.JobID + " " + in.JobName)
	jobMutating := controlMutationRE.MatchString(jobSubject)
	jobSchemaMigration := migrationRE.MatchString(jobSubject)
	explicitVerify := verifyRE.MatchString(subject)
	migrationProven := localDataPlaneRE.MatchString(in.EvidenceText) && ephemeralBoundaryRE.MatchString(in.EvidenceText)

	if fit, gap, done := classifyMutations(jobMutating, jobSchemaMigration, workflowMutating, explicitVerify, migrationProven); done {
		return fit, gap
	}
	return classifyCapabilities(in)
}

func classifyMutations(jobMutating, jobSchemaMigration, workflowMutating, explicitVerify, migrationProven bool) (string, *string, bool) {
	if jobMutating || (jobSchemaMigration && !explicitVerify) {
		return "no-go-excluded", strPtr("job performs release/deploy/control-plane mutation; only controlled CD evidence can revisit it"), true
	}
	if jobSchemaMigration && !workflowMutating && !migrationProven {
		return "conditional", strPtr("schema/data migration boundary needs local ephemeral isolation proof before shadow execution"), true
	}
	if workflowMutating && explicitVerify {
		return "conditional", strPtr("verification job is coupled to a mutation pipeline; extract artifact/input contract before shadow execution"), true
	}
	if workflowMutating {
		return "no-go-excluded", strPtr("workflow-level mutation or synchronization is outside ephemeral CI workload cutover"), true
	}
	return "", nil, false
}

func classifyCapabilities(in ClassifyInput) (string, *string) {
	if len(in.WritePermissions) > 0 {
		return "conditional", strPtr("job requires GitHub write permissions (" + strings.Join(in.WritePermissions, ",") + "); trust/capability gate must prove scoped execution")
	}
	if len(in.HostCapabilities) > 0 {
		return "conditional", strPtr("job requires host/provenance capabilities (" + strings.Join(in.HostCapabilities, ",") + "); trust/capability gate must prove isolation")
	}
	if strings.Contains(in.RunsOn, "${{") || in.RunsOn == "" {
		return "review-gap", strPtr("runner shape is dynamic or missing, so pool/architecture cannot be mapped deterministically")
	}
	if len(in.Secrets) > 0 {
		return "conditional", strPtr("requires least-privilege SecretRef bindings and proven secret isolation")
	}
	if in.HasServices || in.HasContainer {
		return "conditional", strPtr("requires service/container isolation proof in the selected isolation class")
	}
	if gap := artifactOrCacheGap(in.Artifact, in.Cache); gap != "" {
		return "conditional", strPtr(gap)
	}
	return "go-candidate", nil
}

func artifactOrCacheGap(artifact, cache bool) string {
	var reqs []string
	if artifact {
		reqs = append(reqs, "uses GitHub Actions artifact upload/download; artifact contract must prove name, hash, size, retention and log completeness before shadow execution")
	}
	if cache {
		reqs = append(reqs, "uses dependency/build cache; namespaced CacheStore isolation for tenant, repo, workflow and architecture must be proven before shadow execution")
	}
	return strings.Join(reqs, "; ")
}

func resourceSize(runsOn, workflowName, jobName string) string {
	text := strings.ToLower(runsOn + " " + workflowName + " " + jobName)
	for _, kw := range []string{"heavy", "perf", "e2e", "full-suite"} {
		if strings.Contains(text, kw) {
			return "large"
		}
	}
	for _, kw := range []string{"lint", "policy", "contract", "validate"} {
		if strings.Contains(text, kw) {
			return "small"
		}
	}
	return "standard"
}

func strPtr(s string) *string {
	return &s
}
