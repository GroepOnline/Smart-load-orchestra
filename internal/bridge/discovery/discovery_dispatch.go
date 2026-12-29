package discovery

import (
	"context"
	"encoding/json"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"io"
	"os"
	"strings"
	"time"
)

func directEventFromDiscovery(repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) (bridgepolicy.DirectTriggerEvent, string, string) {
	repo := repository.Repository
	base := bridgepolicy.DirectTriggerEvent{
		Repo:                 repo,
		RepositoryID:         repository.RepositoryID,
		RepositoryVisibility: repository.Visibility,
		RepositoryPrivate:    repository.Private != nil && *repository.Private,
		HeadSHA:              candidate.HeadSHA,
		TreeSHA:              candidate.TreeSHA,
		DeliveryID:           fmt.Sprintf("discovery:%s:%s:%s", strings.ToLower(repo), candidate.SourceType, candidate.HeadSHA),
	}
	if candidate.TreeResolution != "RESOLVED_AUTHENTICATED_READ" {
		return base, "", "tree_resolution_blocked"
	}
	switch candidate.SourceType {
	case "default_branch":
		base.Event = "push"
		base.Ref = candidate.Ref
		base.FreshnessRef = candidate.Ref
		base.DeliveryID = fmt.Sprintf("discovery:%s:default_branch:%s:%s", strings.ToLower(repo), candidate.Ref, candidate.HeadSHA)
	case "pull_request":
		if candidate.SameRepository == nil || !*candidate.SameRepository || !strings.EqualFold(candidate.HeadRepo, repo) {
			return base, "", "fork_or_unknown_head"
		}
		base.Event = "pull_request"
		base.Action = bridgepolicy.DiscoveryObservedAction
		base.Ref = candidate.Ref
		base.BaseRef = candidate.BaseRef
		base.BaseSHA = candidate.BaseSHA
		base.PullNumber = candidate.PullNumber
		base.Draft = candidate.Draft
		base.FreshnessRef = "refs/heads/" + candidate.Ref
		base.DeliveryID = fmt.Sprintf("discovery:%s:pull_request:%d:%s", strings.ToLower(repo), candidate.PullNumber, candidate.HeadSHA)
	default:
		return base, "", "source_type_blocked"
	}
	return base, base.DeliveryID, ""
}

func discoveryCandidateDedupeKey(repo string, candidate sourceDiscoveryCandidate) string {
	sourceIdentity := candidate.Ref
	if candidate.SourceType == "pull_request" {
		sourceIdentity = fmt.Sprintf("pull/%d", candidate.PullNumber)
	}
	return strings.ToLower(repo) + "|" + candidate.SourceType + "|" + sourceIdentity + "|" + candidate.HeadSHA
}

func executeDiscoveryAdmissions(ctx context.Context, policy *bridgepolicy.CanaryPolicy, report *sourceDiscoveryReport, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, inventory *bridgepolicy.DirectRouteInventory, target string, client *httpclient.Client, stderr io.Writer) (dispatchDiscoveryReport, int) {
	out := dispatchDiscoveryReport{
		Kind:                "chef.bridge.discovery_admission",
		SchemaVersion:       "1.0",
		DiscoveryObservedAt: report.ObservedAt,
		Items:               []discoveryAdmissionItem{},
	}
	exitCode := 0
	seenCandidates := map[string]bool{}
	for _, repo := range report.Repositories {
		for _, candidate := range repo.Candidates {
			out.CandidatesSeen++
			event, provenanceID, blocked := directEventFromDiscovery(repo, candidate)
			candidateKey := discoveryCandidateDedupeKey(repo.Repository, candidate)
			if seenCandidates[candidateKey] {
				if blocked == "" {
					blocked = "duplicate_candidate"
				}
			} else {
				seenCandidates[candidateKey] = true
			}
			item := discoveryAdmissionItem{
				Repository:         repo.Repository,
				SourceType:         candidate.SourceType,
				Ref:                candidate.Ref,
				PullNumber:         candidate.PullNumber,
				HeadSHA:            candidate.HeadSHA,
				TreeSHA:            candidate.TreeSHA,
				SourceProvenanceID: provenanceID,
				BlockedReason:      blocked,
			}
			if blocked != "" {
				out.Items = append(out.Items, item)
				continue
			}
			out.CandidatesEligible++
			reports, code := bridgedirect.ExecuteDirectAdmissions(ctx, "dispatch-discovery", policy, event, resolver, classifier, inventory, target, client, stderr)
			item.Admissions = reports
			if code != 0 {
				exitCode = 1
			}
			out.Items = append(out.Items, item)
		}
	}
	return out, exitCode
}

type dispatchDirectSourceOptions struct {
	policyPath        string
	inputPath         string
	target            string
	githubAPIURL      string
	githubTokenFile   string
	routeInventory    string
	classifierCommand string
	timeout           time.Duration
}

func parseDispatchDirectSourceOptions(command, inputName, inputDescription string, args []string, stderr io.Writer) (dispatchDirectSourceOptions, int) {
	opts := dispatchDirectSourceOptions{}
	fs := bridgecontrol.NewFlagSet(command, stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	inputPath := fs.String(inputName, "", inputDescription+" ('-' reads stdin; required)")
	endpointFlag := fs.String("endpoint", "", "control-plane jobs endpoint or base URL (overrides "+bridgecontrol.EnvControlEndpoint+")")
	githubAPIURL := fs.String("github-api-url", "", "GitHub REST API base URL used to re-resolve exact commit trees (required)")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub API token used for exact tree readback (required)")
	routeInventory := fs.String("route-inventory", "", "path to the ci-runners inventory/workflow-routing.json contract mirror (required)")
	classifierCommand := fs.String("classifier-command", "", "absolute path to the ci-runners exact workflow classification command wrapper (required)")
	timeout := fs.Duration("control-timeout", 30*time.Second, "overall control and GitHub readback budget")
	if code := bridgecontrol.ParseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge %s: unexpected arguments: %v\n", command, fs.Args())
		return opts, 1
	}
	missing := []string{}
	for name, value := range map[string]string{
		"--policy":             *policyPath,
		"--" + inputName:       *inputPath,
		"--github-api-url":     strings.TrimSpace(*githubAPIURL),
		"--github-token-file":  strings.TrimSpace(*githubTokenFile),
		"--route-inventory":    strings.TrimSpace(*routeInventory),
		"--classifier-command": strings.TrimSpace(*classifierCommand),
	} {
		if value == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge %s: missing required flags: %s\n", command, strings.Join(missing, ", "))
		return opts, 1
	}
	if !bridgecontrol.SecureGitHubAPIURL(strings.TrimSpace(*githubAPIURL)) {
		bridgecontrol.Warn(stderr, "chef-bridge %s: --github-api-url must use https, or http only on loopback for tests\n", command)
		return opts, 1
	}
	endpoint := strings.TrimSpace(*endpointFlag)
	if endpoint == "" {
		endpoint = os.Getenv(bridgecontrol.EnvControlEndpoint)
	}
	if endpoint == "" {
		bridgecontrol.Warn(stderr, "chef-bridge %s: endpoint is required (set --endpoint or %s)\n", command, bridgecontrol.EnvControlEndpoint)
		return opts, 1
	}
	target, err := bridgecontrol.CanonicalJobsEndpoint(endpoint)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge %s: %v\n", command, err)
		return opts, 1
	}
	if *timeout <= 0 {
		bridgecontrol.Warn(stderr, "chef-bridge %s: --control-timeout must be positive\n", command)
		return opts, 1
	}
	opts.policyPath = *policyPath
	opts.inputPath = *inputPath
	opts.target = target
	opts.githubAPIURL = strings.TrimSpace(*githubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(*githubTokenFile)
	opts.routeInventory = strings.TrimSpace(*routeInventory)
	opts.classifierCommand = strings.TrimSpace(*classifierCommand)
	opts.timeout = *timeout
	return opts, -1
}

func parseDispatchDiscoveryOptions(args []string, stderr io.Writer) (dispatchDirectSourceOptions, int) {
	return parseDispatchDirectSourceOptions("dispatch-discovery", "discovery", "path to ci-runners discovery report JSON", args, stderr)
}

func parseDispatchSourceQueueOptions(args []string, stderr io.Writer) (dispatchDirectSourceOptions, int) {
	return parseDispatchDirectSourceOptions("dispatch-source-queue", "queue", "path to one direct-source queue/archive envelope JSON", args, stderr)
}

type dispatchDirectExecutionSetup struct {
	policy     *bridgepolicy.CanaryPolicy
	inventory  *bridgepolicy.DirectRouteInventory
	resolver   bridgepolicy.CommitTreeResolver
	classifier bridgeworkflow.WorkflowClassifier
	client     *httpclient.Client
}

func prepareDispatchDirectExecution(opts dispatchDirectSourceOptions) (dispatchDirectExecutionSetup, error) {
	setup := dispatchDirectExecutionSetup{}
	var err error
	setup.policy, err = bridgepolicy.LoadCanaryPolicy(opts.policyPath)
	if err != nil {
		return setup, err
	}
	setup.inventory, err = bridgepolicy.LoadDirectRouteInventory(opts.routeInventory)
	if err != nil {
		return setup, err
	}
	token, err := bridgecontrol.ReadSecretFile(opts.githubTokenFile)
	if err != nil {
		return setup, fmt.Errorf("read github token file: %w", err)
	}
	setup.resolver, err = githubbridge.NewChecksClient(opts.githubAPIURL, string(token), bridgecontrol.Version(), opts.timeout)
	if err != nil {
		return setup, fmt.Errorf("configure github commit tree resolver: %w", err)
	}
	setup.classifier, err = bridgeworkflow.NewCommandWorkflowClassifier(opts.classifierCommand, string(token))
	if err != nil {
		return setup, fmt.Errorf("configure workflow classifier: %w", err)
	}
	setup.client, err = bridgecontrol.NewControlClient(opts.timeout)
	if err != nil {
		return setup, fmt.Errorf("configure control client: %w", err)
	}
	return setup, nil
}

func CmdDispatchDiscovery(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseDispatchDiscoveryOptions(args, stderr)
	if code >= 0 {
		return code
	}
	report, err := loadSourceDiscoveryReport(opts.inputPath, stdin)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return 1
	}
	setup, err := prepareDispatchDirectExecution(opts)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()
	out, exitCode := executeDiscoveryAdmissions(ctx, setup.policy, report, setup.resolver, setup.classifier, setup.inventory, opts.target, setup.client, stderr)
	data, err := json.Marshal(out)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-discovery: encode report: %v\n", err)
		return 1
	}
	if _, err := stdout.Write(append(data, '\n')); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-discovery: write report: %v\n", err)
		return 1
	}
	return exitCode
}

type dispatchSourceQueueReport struct {
	Kind          string                               `json:"kind"`
	SchemaVersion string                               `json:"schema_version"`
	Event         string                               `json:"event"`
	Action        string                               `json:"action,omitempty"`
	DeliveryID    string                               `json:"delivery_id"`
	Admissions    []bridgedirect.DirectAdmissionReport `json:"admissions"`
}

func CmdDispatchSourceQueue(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseDispatchSourceQueueOptions(args, stderr)
	if code >= 0 {
		return code
	}
	event, err := bridgedirect.LoadDirectSourceQueueEvent(opts.inputPath, stdin)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-source-queue: %v\n", err)
		return 1
	}
	setup, err := prepareDispatchDirectExecution(opts)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-source-queue: %v\n", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()
	reports, exitCode := bridgedirect.ExecuteDirectAdmissions(ctx, "dispatch-source-queue", setup.policy, event, setup.resolver, setup.classifier, setup.inventory, opts.target, setup.client, stderr)
	out := dispatchSourceQueueReport{
		Kind:          "chef.bridge.source_queue_admission",
		SchemaVersion: "1.0",
		Event:         event.Event,
		Action:        event.Action,
		DeliveryID:    event.DeliveryID,
		Admissions:    reports,
	}
	data, err := json.Marshal(out)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-source-queue: encode report: %v\n", err)
		return 1
	}
	if _, err := stdout.Write(append(data, '\n')); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge dispatch-source-queue: write report: %v\n", err)
		return 1
	}
	return exitCode
}
