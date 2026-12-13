package domain

import (
	"strings"
	"testing"
	"time"
)

func testImpactDigest(ch byte) string {
	return "sha256:" + strings.Repeat(string(ch), 64)
}

func testImpactGitSHA(ch byte) string {
	return strings.Repeat(string(ch), 40)
}

func testJobImpact() *JobImpact {
	return &JobImpact{
		WorkloadID:       "chefgroep-status:test-build",
		WorkloadVersion:  "1",
		Repo:             "GroepOnline/chefgroep-status",
		RepositoryID:     1001,
		HeadSHA:          testImpactGitSHA('a'),
		TreeSHA:          testImpactGitSHA('b'),
		Command:          "npm test",
		LockfileDigest:   testImpactDigest('c'),
		Platform:         "linux/amd64",
		PolicyDigest:     testImpactDigest('d'),
		ScanFreshnessSec: 300,
		ScannedAt:        time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
		DependencyClosure: []ImpactDependency{
			{Name: "node", Digest: testImpactDigest('e')},
			{Name: "npm-lock", Digest: testImpactDigest('f')},
		},
	}
}

func TestImpactIdentityChangesWithEveryIdentityInput(t *testing.T) {
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	baseIdentity := base.ImpactIdentitySHA256()
	if !validSHA256Digest(baseIdentity) {
		t.Fatalf("identity %q is not a sha256 digest", baseIdentity)
	}

	cases := map[string]func(*Job){
		"head_sha":       func(j *Job) { j.Impact.HeadSHA = testImpactGitSHA('1') },
		"tree_sha":       func(j *Job) { j.Impact.TreeSHA = testImpactGitSHA('2') },
		"command":        func(j *Job) { j.Impact.Command = "npm run build" },
		"lockfile":       func(j *Job) { j.Impact.LockfileDigest = testImpactDigest('3') },
		"platform":       func(j *Job) { j.Impact.Platform = "linux/arm64" },
		"trust":          func(j *Job) { j.TrustTier = "untrusted" },
		"policy":         func(j *Job) { j.Impact.PolicyDigest = testImpactDigest('4') },
		"scan freshness": func(j *Job) { j.Impact.ScanFreshnessSec++ },
		"execution timeout": func(j *Job) {
			timeout := int64(600)
			j.Impact.ExecutionTimeoutSec = &timeout
		},
		"checkout fetch depth": func(j *Job) {
			depth := int64(0)
			j.Impact.CheckoutFetchDepth = &depth
		},
		"dependency closure": func(j *Job) { j.Impact.DependencyClosure[0].Digest = testImpactDigest('5') },
		"unknown changes":    func(j *Job) { j.Impact.UnknownChanges = true },
		"workload":           func(j *Job) { j.Impact.WorkloadID = "other" },
		"repo":               func(j *Job) { j.Impact.Repo = "GroepOnline/other" },
		"repository_id":      func(j *Job) { j.Impact.RepositoryID = 2002 },
		"source":             func(j *Job) { j.SourceID = "src_01H8X6R5H6NGQP4WY3D0KZ4S06" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			changed := base
			impact := *base.Impact
			impact.DependencyClosure = append([]ImpactDependency(nil), base.Impact.DependencyClosure...)
			changed.Impact = &impact
			mutate(&changed)
			if got := changed.ImpactIdentitySHA256(); got == baseIdentity {
				t.Fatalf("identity did not change: %q", got)
			}
		})
	}
}

func TestImpactIdentityCanonicalizesDependencyOrderAndExcludesScanTime(t *testing.T) {
	first := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	secondImpact := *first.Impact
	secondImpact.DependencyClosure = []ImpactDependency{
		first.Impact.DependencyClosure[1], first.Impact.DependencyClosure[0],
	}
	secondImpact.ScannedAt = secondImpact.ScannedAt.Add(time.Minute)
	secondImpact.CurrentHeadSHA = testImpactGitSHA('9')
	secondImpact.FreshnessRef = "refs/heads/other"
	second := first
	second.Impact = &secondImpact
	if first.ImpactIdentitySHA256() != second.ImpactIdentitySHA256() {
		t.Fatal("dependency order, scan time or freshness evidence changed canonical impact identity")
	}
}

func TestImpactIdentityCanonicalizesLegacyCheckoutDepthDefault(t *testing.T) {
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	legacyIdentity := base.ImpactIdentitySHA256()
	explicit := base
	impact := *base.Impact
	depth := int64(1)
	impact.CheckoutFetchDepth = &depth
	explicit.Impact = &impact
	if explicit.ImpactIdentitySHA256() != legacyIdentity {
		t.Fatal("explicit depth-one checkout identity differs from legacy depth-one default")
	}
	depth = 2
	if explicit.ImpactIdentitySHA256() == legacyIdentity {
		t.Fatal("depth-two checkout identity matches legacy depth-one default")
	}
}

func TestImpactScanFreshness(t *testing.T) {
	impact := testJobImpact()
	if !impact.ScanFreshAt(impact.ScannedAt.Add(299 * time.Second)) {
		t.Fatal("scan inside freshness window is not fresh")
	}
	if impact.ScanFreshAt(impact.ScannedAt.Add(300*time.Second)) || impact.ScanFreshAt(impact.ScannedAt.Add(-time.Second)) {
		t.Fatal("expired or future scan classified as fresh")
	}
}

func TestValidFreshnessRefBoundary(t *testing.T) {
	for _, ref := range []string{
		"refs/heads/main",
		"refs/heads/feature/local-ci",
		"refs/tags/v1.2.3",
	} {
		if !ValidFreshnessRef(ref) {
			t.Fatalf("valid freshness ref %q rejected", ref)
		}
	}
	for name, ref := range map[string]string{
		"empty":             "",
		"branch shorthand":  "main",
		"pull pseudo ref":   "refs/pull/1/head",
		"remote ref":        "refs/remotes/origin/main",
		"double dot":        "refs/heads/a..b",
		"double slash":      "refs/heads/a//b",
		"space":             "refs/heads/a b",
		"colon":             "refs/heads/a:b",
		"dot component":     "refs/heads/.hidden",
		"lock suffix":       "refs/heads/main.lock",
		"at brace":          "refs/heads/main@{1}",
		"trailing slash":    "refs/heads/main/",
		"control character": "refs/heads/main\x00",
	} {
		if ValidFreshnessRef(ref) {
			t.Fatalf("invalid freshness ref %s %q accepted", name, ref)
		}
	}
}

func TestValidPullMergeRefBoundary(t *testing.T) {
	for _, ref := range []string{"refs/pull/1/merge", "refs/pull/123456789/merge"} {
		if !ValidPullMergeRef(ref) || !ValidExecutionFreshnessRef(ref) {
			t.Fatalf("valid pull merge ref %q rejected", ref)
		}
	}
	for name, ref := range map[string]string{
		"head pseudo ref":  "refs/pull/1/head",
		"zero number":      "refs/pull/0/merge",
		"leading zero":     "refs/pull/01/merge",
		"missing number":   "refs/pull//merge",
		"non numeric":      "refs/pull/x/merge",
		"extra component":  "refs/pull/1/merge/extra",
		"oversized number": "refs/pull/12345678901234567890/merge",
	} {
		if ValidPullMergeRef(ref) || ValidExecutionFreshnessRef(ref) {
			t.Fatalf("invalid pull merge ref %s %q accepted", name, ref)
		}
	}
	if ValidPullMergeRef("refs/heads/pull/1/merge") {
		t.Fatal("ordinary branch shape accepted as pull merge pseudo-ref")
	}
}

func TestValidMergeGroupRefBoundary(t *testing.T) {
	for _, ref := range []string{
		"refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333",
		"refs/heads/gh-readonly-queue/releases/v1/pr-123456789-0123456789abcdef0123456789abcdef01234567",
	} {
		if !ValidMergeGroupRef(ref) || !ValidExecutionFreshnessRef(ref) {
			t.Fatalf("valid merge group ref %q rejected", ref)
		}
	}
	for name, ref := range map[string]string{
		"missing queue prefix": "refs/heads/main/pr-7-3333333333333333333333333333333333333333",
		"non numeric pull":     "refs/heads/gh-readonly-queue/main/pr-x-3333333",
		"leading zero pull":    "refs/heads/gh-readonly-queue/main/pr-07-3333333",
		"missing suffix":       "refs/heads/gh-readonly-queue/main/pr-7",
		"short suffix":         "refs/heads/gh-readonly-queue/main/pr-7-333333",
		"abbreviated suffix":   "refs/heads/gh-readonly-queue/main/pr-7-3333333",
		"long suffix":          "refs/heads/gh-readonly-queue/main/pr-7-33333333333333333333333333333333333333333333333333333333333333333333333333",
		"uppercase suffix":     "refs/heads/gh-readonly-queue/main/pr-7-ABCDEF1",
		"extra suffix dash":    "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333-extra",
		"space":                "refs/heads/gh-readonly-queue/main/pr-7-3333 33",
	} {
		if ValidMergeGroupRef(ref) {
			t.Fatalf("invalid merge group ref %s %q accepted", name, ref)
		}
	}
}

func TestJobImpactValidationAcceptsMergeGroupSourceEvent(t *testing.T) {
	impact := testJobImpact()
	impact.FreshnessRef = "refs/heads/gh-readonly-queue/main/pr-7-3333333333333333333333333333333333333333"
	impact.SourceEvent = testImpactSourceEvent()
	impact.SourceEvent.EventType = "merge_group"
	impact.SourceEvent.Ref = impact.FreshnessRef
	impact.SourceEvent.PullNumber = 0
	impact.SourceEvent.TriggerEvents = []string{"merge_group"}
	impact.SourceEvent.ExecutionSemantics = "EXACT_SOURCE_EVENT"
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact merge_group impact rejected: %v", err)
	}
	impact.SourceEvent.PullNumber = 7
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("merge_group impact with pull number accepted")
	}
}

func TestJobImpactValidationRejectsMalformedFreshnessRef(t *testing.T) {
	impact := testJobImpact()
	impact.FreshnessRef = "refs/pull/1/head"
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("malformed freshness ref accepted")
	}
	impact.FreshnessRef = "refs/heads/main"
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact branch freshness ref rejected: %v", err)
	}
	impact.FreshnessRef = "refs/pull/7/merge"
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact pull merge freshness ref rejected: %v", err)
	}
}

func testImpactWorkflowSelector() ImpactWorkflowSelector {
	group := "chefgroep-ci-ephemeral"
	return ImpactWorkflowSelector{Group: &group, Labels: []string{"chefgroep-ci-oci"}}
}

func testImpactSourceEvent() *ImpactSourceEvent {
	return &ImpactSourceEvent{
		EventType:                "push",
		Ref:                      "refs/heads/main",
		WorkflowPath:             ".github/workflows/ci.yml",
		WorkflowJobID:            "test",
		WorkflowBlobSHA:          testImpactGitSHA('c'),
		TriggerEvents:            []string{"push"},
		ExecutionSemantics:       "EXACT_SOURCE_EVENT",
		SelectorState:            "STATIC",
		Selectors:                []ImpactWorkflowSelector{testImpactWorkflowSelector()},
		TargetUntrustedEphemeral: true,
		Concurrency: &ImpactWorkflowConcurrency{
			Group:            "Deployment verifier CI-19",
			CancelInProgress: true,
		},
		Capabilities: &ImpactWorkflowCapabilities{
			WritePermissions:     []string{},
			PermissionResolution: "JOB_EXPLICIT",
			SecretReferences:     []string{},
		},
		FindingCodes:                []string{},
		ClassificationMode:          ImpactWorkflowClassificationMode,
		ClassificationSchemaVersion: ImpactWorkflowClassificationSchemaVersion,
		ClassificationObservedAt:    time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC),
	}
}

func TestImpactSourceEventValidationAndIdentity(t *testing.T) {
	impact := testJobImpact()
	impact.SourceEvent = testImpactSourceEvent()
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("valid source event manifest rejected: %v", err)
	}
	hostedImpact := *impact
	hostedSource := *impact.SourceEvent
	hostedSource.TargetUntrustedEphemeral = false
	hostedImpact.SourceEvent = &hostedSource
	if err := ValidateJobImpact(&hostedImpact); err != nil {
		t.Fatalf("hosted-origin clean capability manifest rejected: %v", err)
	}
	lanePinningImpact := *impact
	lanePinningSource := *impact.SourceEvent
	lanePinningSource.FindingCodes = []string{"MISSING_SCALE_SET_GROUP"}
	lanePinningImpact.SourceEvent = &lanePinningSource
	if err := ValidateJobImpact(&lanePinningImpact); err != nil {
		t.Fatalf("original-lane pinning marker rejected: %v", err)
	}
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: impact}
	baseIdentity := base.ImpactIdentitySHA256()
	changedImpact := *impact
	changedSource := *impact.SourceEvent
	changedSource.WorkflowBlobSHA = testImpactGitSHA('4')
	changedImpact.SourceEvent = &changedSource
	changed := base
	changed.Impact = &changedImpact
	if changed.ImpactIdentitySHA256() == baseIdentity {
		t.Fatal("workflow classification identity input did not change impact identity")
	}
	permissionImpact := *impact
	permissionSource := *impact.SourceEvent
	permissionCapabilities := *impact.SourceEvent.Capabilities
	permissionCapabilities.PermissionResolution = "WORKFLOW_EXPLICIT"
	permissionSource.Capabilities = &permissionCapabilities
	permissionImpact.SourceEvent = &permissionSource
	permissionChanged := base
	permissionChanged.Impact = &permissionImpact
	if permissionChanged.ImpactIdentitySHA256() == baseIdentity {
		t.Fatal("permission resolution evidence did not change canonical workload identity")
	}
	selectorImpact := *impact
	selectorSource := *impact.SourceEvent
	selectorSource.Selectors = []ImpactWorkflowSelector{{Labels: []string{"other-label"}}}
	selectorImpact.SourceEvent = &selectorSource
	selectorChanged := base
	selectorChanged.Impact = &selectorImpact
	if selectorChanged.ImpactIdentitySHA256() == baseIdentity {
		t.Fatal("runner selector evidence did not change canonical workload identity")
	}
	concurrencyImpact := *impact
	concurrencySource := *impact.SourceEvent
	concurrencySource.Concurrency = &ImpactWorkflowConcurrency{Group: "other-group", CancelInProgress: true}
	concurrencyImpact.SourceEvent = &concurrencySource
	concurrencyChanged := base
	concurrencyChanged.Impact = &concurrencyImpact
	if concurrencyChanged.ImpactIdentitySHA256() == baseIdentity {
		t.Fatal("workflow concurrency evidence did not change canonical workload identity")
	}
	upperConcurrencyImpact := *impact
	upperConcurrencySource := *impact.SourceEvent
	upperConcurrencySource.Concurrency = &ImpactWorkflowConcurrency{Group: "DEPLOYMENT VERIFIER CI-19", CancelInProgress: true}
	upperConcurrencyImpact.SourceEvent = &upperConcurrencySource
	upperConcurrencyChanged := base
	upperConcurrencyChanged.Impact = &upperConcurrencyImpact
	if upperConcurrencyChanged.ImpactIdentitySHA256() != baseIdentity {
		t.Fatal("concurrency group casing changed canonical workload identity")
	}
	orderedImpact := *impact
	orderedSource := *impact.SourceEvent
	orderedGroup := "chefgroep-ci-ephemeral"
	orderedSource.Selectors = []ImpactWorkflowSelector{{Group: &orderedGroup, Labels: []string{"z-label", "a-label"}}}
	orderedImpact.SourceEvent = &orderedSource
	reorderedImpact := *impact
	reorderedSource := *impact.SourceEvent
	reorderedGroup := "chefgroep-ci-ephemeral"
	reorderedSource.Selectors = []ImpactWorkflowSelector{{Group: &reorderedGroup, Labels: []string{"a-label", "z-label"}}}
	reorderedImpact.SourceEvent = &reorderedSource
	orderedJob := base
	orderedJob.Impact = &orderedImpact
	reorderedJob := base
	reorderedJob.Impact = &reorderedImpact
	if orderedJob.ImpactIdentitySHA256() != reorderedJob.ImpactIdentitySHA256() {
		t.Fatal("runner selector label order changed canonical workload identity")
	}
	observedImpact := *impact
	observedSource := *impact.SourceEvent
	observedSource.ClassificationObservedAt = observedSource.ClassificationObservedAt.Add(time.Minute)
	observedImpact.SourceEvent = &observedSource
	observed := base
	observed.Impact = &observedImpact
	if observed.ImpactIdentitySHA256() != baseIdentity {
		t.Fatal("classification observation time changed canonical workload identity")
	}
}

func TestImpactSourceEventValidationFailClosed(t *testing.T) {
	cases := map[string]func(*ImpactSourceEvent){
		"pull_request_target semantics": func(s *ImpactSourceEvent) { s.ExecutionSemantics = "TRUSTED_BASE_EVENT" },
		"missing trigger":               func(s *ImpactSourceEvent) { s.TriggerEvents = []string{"pull_request"} },
		"pull number on push":           func(s *ImpactSourceEvent) { s.PullNumber = 7 },
		"dynamic selector":              func(s *ImpactSourceEvent) { s.SelectorState = "DYNAMIC_OR_UNRESOLVED" },
		"missing selectors":             func(s *ImpactSourceEvent) { s.Selectors = nil },
		"multiple selectors":            func(s *ImpactSourceEvent) { s.Selectors = append(s.Selectors, s.Selectors[0]) },
		"empty selector labels":         func(s *ImpactSourceEvent) { s.Selectors[0].Labels = nil },
		"duplicate selector labels": func(s *ImpactSourceEvent) {
			s.Selectors[0].Labels = append(s.Selectors[0].Labels, s.Selectors[0].Labels[0])
		},
		"empty concurrency group": func(s *ImpactSourceEvent) {
			s.Concurrency.Group = ""
		},
		"leading-space concurrency group": func(s *ImpactSourceEvent) {
			s.Concurrency.Group = " Deployment verifier CI-19"
		},
		"unicode concurrency group": func(s *ImpactSourceEvent) {
			s.Concurrency.Group = "Deployment verifier CI-λ"
		},
		"overlong concurrency group": func(s *ImpactSourceEvent) {
			s.Concurrency.Group = strings.Repeat("a", 257)
		},
		"capability finding":        func(s *ImpactSourceEvent) { s.FindingCodes = []string{"UNTRUSTED_SECRET_REVIEW"} },
		"missing findings array":    func(s *ImpactSourceEvent) { s.FindingCodes = nil },
		"wrong classification mode": func(s *ImpactSourceEvent) { s.ClassificationMode = "READ_ONLY" },
		"bad workflow path":         func(s *ImpactSourceEvent) { s.WorkflowPath = "workflows/ci.yml" },
		"non-UTC classification time": func(s *ImpactSourceEvent) {
			s.ClassificationObservedAt = s.ClassificationObservedAt.In(time.FixedZone("CET", 3600))
		},
		"missing capabilities":        func(s *ImpactSourceEvent) { s.Capabilities = nil },
		"write permission capability": func(s *ImpactSourceEvent) { s.Capabilities.WritePermissions = []string{"contents"} },
		"invalid permission resolution": func(s *ImpactSourceEvent) {
			s.Capabilities.PermissionResolution = "READ_ONLY"
		},
		"inconsistent unknown permission evidence": func(s *ImpactSourceEvent) {
			s.Capabilities.PermissionResolution = "UNKNOWN_REPOSITORY_DEFAULT"
			s.Capabilities.PermissionScopeUnknown = false
		},
		"unknown repository default permission scope": func(s *ImpactSourceEvent) {
			s.Capabilities.PermissionResolution = "UNKNOWN_REPOSITORY_DEFAULT"
			s.Capabilities.PermissionScopeUnknown = true
		},
		"invalid explicit permission scope": func(s *ImpactSourceEvent) {
			s.Capabilities.PermissionResolution = "INVALID_EXPLICIT_PERMISSIONS"
			s.Capabilities.PermissionScopeUnknown = true
		},
		"secret capability": func(s *ImpactSourceEvent) { s.Capabilities.SecretReferences = []string{"DEPLOY_TOKEN"} },
		"artifact capability": func(s *ImpactSourceEvent) {
			s.Capabilities.ActionsArtifactDependency = true
			s.Capabilities.ActionsArtifactStepCount = 1
		},
		"provenance capability":       func(s *ImpactSourceEvent) { s.Capabilities.ProvenanceAttestation = true },
		"inconsistent artifact count": func(s *ImpactSourceEvent) { s.Capabilities.ActionsArtifactStepCount = 1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			impact := testJobImpact()
			source := testImpactSourceEvent()
			mutate(source)
			impact.SourceEvent = source
			if err := ValidateJobImpact(impact); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}
}

func TestJobImpactValidationRejectsNegativeRepositoryID(t *testing.T) {
	impact := testJobImpact()
	impact.RepositoryID = -1
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("negative repository id accepted")
	}
	impact.RepositoryID = 9007199254740992
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("JSON-unsafe repository id accepted")
	}
	impact.RepositoryID = 1001
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("positive repository id rejected: %v", err)
	}
}

func TestJobImpactValidationKeepsRepositoryIDOptionalForExistingLifecycle(t *testing.T) {
	impact := testJobImpact()
	impact.RepositoryID = 0
	impact.SourceEvent = testImpactSourceEvent()
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("legacy workflow concurrency without exact repository id cannot finish lifecycle: %v", err)
	}
	impact.RepositoryID = 1001
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("workflow concurrency with exact repository id rejected: %v", err)
	}
	impact.SourceEvent.Concurrency = nil
	impact.RepositoryID = 0
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("workflow source event without concurrency still requires repository id: %v", err)
	}
}

func TestJobImpactValidationRejectsNonPositiveExecutionTimeout(t *testing.T) {
	for _, timeout := range []int64{0, -1} {
		impact := testJobImpact()
		impact.ExecutionTimeoutSec = &timeout
		if err := ValidateJobImpact(impact); err == nil {
			t.Fatalf("execution timeout %d accepted", timeout)
		}
	}
	impact := testJobImpact()
	timeout := int64(1)
	impact.ExecutionTimeoutSec = &timeout
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("positive execution timeout rejected: %v", err)
	}
	timeout = 9223372037
	impact.ExecutionTimeoutSec = &timeout
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("execution timeout beyond the monotonic timer range accepted")
	}
}

func TestJobImpactValidationRejectsNegativeCheckoutFetchDepth(t *testing.T) {
	impact := testJobImpact()
	depth := int64(-1)
	impact.CheckoutFetchDepth = &depth
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("negative checkout fetch depth accepted")
	}
	for _, valid := range []int64{0, 1, 2} {
		impact = testJobImpact()
		impact.CheckoutFetchDepth = &valid
		if err := ValidateJobImpact(impact); err != nil {
			t.Fatalf("checkout fetch depth %d rejected: %v", valid, err)
		}
	}
}

func TestImpactIdentityCanonicalizesRustComponentOrder(t *testing.T) {
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	requirement := ImpactToolchainRequirement{Toolchain: ToolchainRust, VersionSpec: "1.98.0", Action: "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca", Components: []string{ToolchainComponentRustfmt, ToolchainComponentClippy}}
	impact := *base.Impact
	impact.ToolchainRequirements = []ImpactToolchainRequirement{requirement}
	base.Impact = &impact
	first := base.ImpactIdentitySHA256()
	reordered := *base.Impact
	reorderedRequirement := requirement
	reorderedRequirement.Components = []string{ToolchainComponentClippy, ToolchainComponentRustfmt}
	reordered.ToolchainRequirements = []ImpactToolchainRequirement{reorderedRequirement}
	base.Impact = &reordered
	if base.ImpactIdentitySHA256() != first {
		t.Fatal("rust component input order changed canonical workload identity")
	}
	reorderedRequirement.Components = []string{ToolchainComponentClippy}
	reordered.ToolchainRequirements = []ImpactToolchainRequirement{reorderedRequirement}
	base.Impact = &reordered
	if base.ImpactIdentitySHA256() == first {
		t.Fatal("dropping a rust component did not change canonical workload identity")
	}
}

func testSecondaryCheckout() ImpactSecondaryCheckout {
	return ImpactSecondaryCheckout{
		Repository:   "GroepOnline/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      "7a489b05d4d6de8e22e934dfa6368a86446dcf03",
		TreeSHA:      strings.Repeat("e", 40),
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}
}

func TestSecondaryCheckoutValidationAndIdentity(t *testing.T) {
	impact := testJobImpact()
	impact.SecondaryCheckouts = []ImpactSecondaryCheckout{testSecondaryCheckout()}
	if err := ValidateJobImpact(impact); err != nil {
		t.Fatalf("exact secondary checkout rejected: %v", err)
	}
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: impact}
	baseIdentity := base.ImpactIdentitySHA256()
	for name, mutate := range map[string]func(*ImpactSecondaryCheckout){
		"repository id": func(c *ImpactSecondaryCheckout) { c.RepositoryID++ },
		"head":          func(c *ImpactSecondaryCheckout) { c.HeadSHA = strings.Repeat("f", 40) },
		"tree":          func(c *ImpactSecondaryCheckout) { c.TreeSHA = strings.Repeat("f", 40) },
		"path":          func(c *ImpactSecondaryCheckout) { c.Path = ".other-validator" },
		"fetch depth":   func(c *ImpactSecondaryCheckout) { c.FetchDepth = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			changedImpact := *impact
			checkout := impact.SecondaryCheckouts[0]
			mutate(&checkout)
			changedImpact.SecondaryCheckouts = []ImpactSecondaryCheckout{checkout}
			changed := base
			changed.Impact = &changedImpact
			if changed.ImpactIdentitySHA256() == baseIdentity {
				t.Fatal("secondary checkout evidence did not change canonical workload identity")
			}
		})
	}
}

func TestSecondaryCheckoutOrderChangesIdentity(t *testing.T) {
	first := testSecondaryCheckout()
	second := testSecondaryCheckout()
	second.Repository = "GroepOnline/other-validator"
	second.RepositoryID = 1322419726
	second.HeadSHA = strings.Repeat("b", 40)
	second.TreeSHA = strings.Repeat("c", 40)
	second.Path = ".other-validator"
	impact := testJobImpact()
	impact.SecondaryCheckouts = []ImpactSecondaryCheckout{first, second}
	forward := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: impact}
	reversedImpact := *impact
	reversedImpact.SecondaryCheckouts = []ImpactSecondaryCheckout{second, first}
	reversed := forward
	reversed.Impact = &reversedImpact
	if forward.ImpactIdentitySHA256() == reversed.ImpactIdentitySHA256() {
		t.Fatal("secondary checkout materialization order did not change canonical workload identity")
	}
}

func TestSecondaryCheckoutValidationFailClosed(t *testing.T) {
	for name, mutate := range map[string]func(*ImpactSecondaryCheckout){
		"bad repository":       func(c *ImpactSecondaryCheckout) { c.Repository = "design-system" },
		"zero repository id":   func(c *ImpactSecondaryCheckout) { c.RepositoryID = 0 },
		"unsafe repository id": func(c *ImpactSecondaryCheckout) { c.RepositoryID = 9007199254740992 },
		"bad head":             func(c *ImpactSecondaryCheckout) { c.HeadSHA = strings.Repeat("A", 40) },
		"bad tree":             func(c *ImpactSecondaryCheckout) { c.TreeSHA = strings.Repeat("z", 40) },
		"absolute path":        func(c *ImpactSecondaryCheckout) { c.Path = "/tmp/validator" },
		"parent traversal":     func(c *ImpactSecondaryCheckout) { c.Path = "../validator" },
		"dot path":             func(c *ImpactSecondaryCheckout) { c.Path = "." },
		"git path":             func(c *ImpactSecondaryCheckout) { c.Path = ".git/validator" },
		"space path":           func(c *ImpactSecondaryCheckout) { c.Path = "design system" },
		"negative depth":       func(c *ImpactSecondaryCheckout) { c.FetchDepth = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			impact := testJobImpact()
			checkout := testSecondaryCheckout()
			mutate(&checkout)
			impact.SecondaryCheckouts = []ImpactSecondaryCheckout{checkout}
			if err := ValidateJobImpact(impact); err == nil {
				t.Fatal("invalid secondary checkout accepted")
			}
		})
	}
	impact := testJobImpact()
	impact.SecondaryCheckouts = []ImpactSecondaryCheckout{testSecondaryCheckout(), testSecondaryCheckout()}
	if err := ValidateJobImpact(impact); err == nil {
		t.Fatal("duplicate secondary checkout path accepted")
	}
}
