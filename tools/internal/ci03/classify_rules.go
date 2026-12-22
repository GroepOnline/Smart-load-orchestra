package ci03

import (
	"fmt"
	"slices"
	"strings"
)

// WritePermissionScopes returns sorted non-read/non-none permission scopes.
func WritePermissionScopes(permissions any) []string {
	switch p := permissions.(type) {
	case string:
		if p == "write-all" {
			return []string{"write-all"}
		}
		return []string{}
	case map[string]any:
		scopes := make([]string, 0)
		for scope, level := range p {
			l := strings.ToLower(fmt.Sprint(level))
			if l != "read" && l != "none" {
				scopes = append(scopes, scope)
			}
		}
		slices.Sort(scopes)
		return scopes
	default:
		return []string{}
	}
}

// HostCapabilityHits returns sorted lowercase host capability tokens found in uses/runs.
func HostCapabilityHits(uses, runs []string) []string {
	seen := make(map[string]struct{})
	for _, list := range [][]string{uses, runs} {
		for _, text := range list {
			for _, m := range hostCapabilityRe.FindAllStringSubmatch(text, -1) {
				seen[strings.ToLower(m[1])] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for hit := range seen {
		out = append(out, hit)
	}
	slices.Sort(out)
	return out
}

type secretClassRule struct {
	class    string
	contains []string
	prefixes []string
}

var secretClassRules = []secretClassRule{
	{class: "notification-webhook", contains: []string{"WEBHOOK"}},
	{class: "package-publish", contains: []string{"NPM", "PYPI"}},
	{class: "cloud-edge", contains: []string{"CLOUDFLARE"}, prefixes: []string{"R2_"}},
	{class: "ssh-deploy", contains: []string{"SSH", "KNOWN_HOSTS"}},
	{class: "analytics", contains: []string{"POSTHOG", "DATADOG"}, prefixes: []string{"DD_"}},
	{class: "control-plane-automation", contains: []string{"LINEAR", "NOTION", "FACTORY", "CHEF_"}},
	{class: "tailscale-control", contains: []string{"TAILSCALE"}, prefixes: []string{"TS_"}},
	{class: "data-plane", contains: []string{"CLICKHOUSE"}},
}

func matchesSecretRule(upper string, rule secretClassRule) bool {
	for _, sub := range rule.contains {
		if strings.Contains(upper, sub) {
			return true
		}
	}
	for _, pre := range rule.prefixes {
		if strings.HasPrefix(upper, pre) {
			return true
		}
	}
	return false
}

// SecretClass classifies a GitHub Actions secret name.
func SecretClass(name string) string {
	upper := strings.ToUpper(name)
	if upper == "GITHUB_TOKEN" {
		return "github-actions-token"
	}
	for _, rule := range secretClassRules {
		if matchesSecretRule(upper, rule) {
			return rule.class
		}
	}
	return "external-service"
}

// ClassifyInput holds the parameters for classifying a workflow job.
type ClassifyInput struct {
	Repo             string
	WorkflowName     string
	JobID            string
	JobName          string
	RunsOn           string
	Secrets          []string
	HasServices      bool
	Container        bool
	EvidenceText     string
	WritePermissions []string
	HostCapabilities []string
	Artifact         bool
	Cache            bool
}

// Classify returns the fit class and optional blocking gap for a workflow job.
func Classify(in ClassifyInput) (string, string) {
	subject := githubExpressionRe.ReplaceAllString(in.WorkflowName+" "+in.JobID+" "+in.JobName, "")
	workflowMutating := controlMutationRe.MatchString(in.WorkflowName) || migrationRe.MatchString(in.WorkflowName)
	jobSubject := githubExpressionRe.ReplaceAllString(in.JobID+" "+in.JobName, "")
	jobMutating := controlMutationRe.MatchString(jobSubject)
	jobSchemaMigration := migrationRe.MatchString(jobSubject)
	dynamicRunner := strings.Contains(in.RunsOn, "${{") || in.RunsOn == ""
	explicitVerify := verifyRe.MatchString(subject)
	migrationProven := localDataPlaneRe.MatchString(in.EvidenceText) && ephemeralBoundaryRe.MatchString(in.EvidenceText)

	if fit, gap, done := classifyMutation(jobMutating, jobSchemaMigration, workflowMutating, explicitVerify, migrationProven); done {
		return fit, gap
	}
	return classifyCapabilities(in, dynamicRunner)
}

func classifyMutation(jobMutating, jobSchemaMigration, workflowMutating, explicitVerify, migrationProven bool) (string, string, bool) {
	if jobMutating || (jobSchemaMigration && !explicitVerify) {
		return "no-go-excluded", "job performs release/deploy/control-plane mutation; only controlled CD evidence can revisit it", true
	}
	if jobSchemaMigration && !workflowMutating && !migrationProven {
		return "conditional", "schema/data migration boundary needs local ephemeral isolation proof before shadow execution", true
	}
	if workflowMutating && explicitVerify {
		return "conditional", "verification job is coupled to a mutation pipeline; extract artifact/input contract before shadow execution", true
	}
	if workflowMutating {
		return "no-go-excluded", "workflow-level mutation or synchronization is outside ephemeral CI workload cutover", true
	}
	return "", "", false
}

func classifyCapabilities(in ClassifyInput, dynamicRunner bool) (string, string) {
	if len(in.WritePermissions) > 0 {
		return "conditional", "job requires GitHub write permissions (" + strings.Join(in.WritePermissions, ",") + "); trust/capability gate must prove scoped execution"
	}
	if len(in.HostCapabilities) > 0 {
		return "conditional", "job requires host/provenance capabilities (" + strings.Join(in.HostCapabilities, ",") + "); trust/capability gate must prove isolation"
	}
	if dynamicRunner {
		return "review-gap", "runner shape is dynamic or missing, so pool/architecture cannot be mapped deterministically"
	}
	if len(in.Secrets) > 0 {
		return "conditional", "requires least-privilege SecretRef bindings and proven secret isolation"
	}
	if in.HasServices || in.Container {
		return "conditional", "requires service/container isolation proof in the selected isolation class"
	}
	if gap := artifactOrCacheGap(in.Artifact, in.Cache); gap != "" {
		return "conditional", gap
	}
	return "go-candidate", ""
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
	if strings.Contains(text, "heavy") || strings.Contains(text, "perf") || strings.Contains(text, "e2e") || strings.Contains(text, "full-suite") {
		return "large"
	}
	if strings.Contains(text, "lint") || strings.Contains(text, "policy") || strings.Contains(text, "contract") || strings.Contains(text, "validate") {
		return "small"
	}
	return "standard"
}
