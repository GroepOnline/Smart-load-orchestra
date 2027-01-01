package control

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"go.yaml.in/yaml/v3"
)

func contractDigest(ch byte) string {
	return "sha256:" + strings.Repeat(string(ch), 64)
}

func contractImpact() *domain.JobImpact {
	executionTimeoutSec := int64(600)
	checkoutFetchDepth := int64(0)
	return &domain.JobImpact{
		WorkloadID:          "workload",
		WorkloadVersion:     "1",
		Repo:                "GroepOnline/chefgroep-status",
		RepositoryID:        1001,
		HeadSHA:             strings.Repeat("a", 40),
		CurrentHeadSHA:      strings.Repeat("a", 40),
		FreshnessRef:        "refs/heads/main",
		TreeSHA:             strings.Repeat("b", 40),
		Command:             "npm test",
		LockfileDigest:      contractDigest('c'),
		Platform:            "linux/amd64",
		PolicyDigest:        contractDigest('d'),
		ScanFreshnessSec:    300,
		ExecutionTimeoutSec: &executionTimeoutSec,
		CheckoutFetchDepth:  &checkoutFetchDepth,
		SecondaryCheckouts: []domain.ImpactSecondaryCheckout{
			{Repository: "GroepOnline/design-system", RepositoryID: 1322419725, HeadSHA: "7a489b05d4d6de8e22e934dfa6368a86446dcf03", TreeSHA: strings.Repeat("e", 40), Path: ".design-system-validator", FetchDepth: 1},
		},
		ToolchainRequirements: []domain.ImpactToolchainRequirement{
			{Toolchain: domain.ToolchainNode, VersionSpec: "22", Action: "actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020"},
			{Toolchain: domain.ToolchainRust, VersionSpec: "1.98.0", Action: "dtolnay/rust-toolchain@39008827e6b4319a349e9a42dfc90579dd25f1ca", Components: []string{domain.ToolchainComponentClippy, domain.ToolchainComponentRustfmt}},
			{Toolchain: domain.ToolchainUV, VersionSpec: "0.13.15", Action: "astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951"},
		},
		ScannedAt: time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
		DependencyClosure: []domain.ImpactDependency{
			{Name: "node", Digest: contractDigest('e')},
		},
		UnknownChanges: true,
		SourceEvent: &domain.ImpactSourceEvent{
			EventType:                "push",
			Ref:                      "refs/heads/main",
			WorkflowPath:             ".github/workflows/ci.yml",
			WorkflowJobID:            "test",
			WorkflowBlobSHA:          strings.Repeat("c", 40),
			TriggerEvents:            []string{"push"},
			ExecutionSemantics:       "EXACT_SOURCE_EVENT",
			SelectorState:            "STATIC",
			Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
			TargetUntrustedEphemeral: true,
			Capabilities: &domain.ImpactWorkflowCapabilities{
				WritePermissions:     []string{},
				PermissionResolution: "JOB_EXPLICIT",
				SecretReferences:     []string{},
			},
			FindingCodes:                []string{},
			ClassificationMode:          domain.ImpactWorkflowClassificationMode,
			ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
			ClassificationObservedAt:    time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC),
		},
	}
}

func TestJobImpactRoundTripThroughGeneratedContract(t *testing.T) {
	job := domain.Job{Impact: contractImpact()}
	generated, err := generatedJobFromDomain(job)
	if err != nil {
		t.Fatal(err)
	}
	if generated.Impact == nil {
		t.Fatal("generated Job contract dropped impact")
	}
	roundTrip, err := domainJobFromGenerated(generated)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(job.Impact, roundTrip.Impact) {
		t.Fatalf("impact round trip mismatch:\n%+v\n%+v", job.Impact, roundTrip.Impact)
	}
}

func TestJobAdmissionMatchesClientOwnedJobContract(t *testing.T) {
	raw, err := os.ReadFile("../../../api/openapi/control-v1.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
				Required   []string       `yaml:"required"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	job := doc.Components.Schemas["Job"]
	admission := doc.Components.Schemas["JobAdmission"]
	if len(job.Properties) == 0 || len(admission.Properties) == 0 {
		t.Fatal("Job and JobAdmission contract properties must be present")
	}
	serverOwned := map[string]bool{
		"id": true, "schema_version": true, "revision": true,
		"created_at": true, "updated_at": true, "retry_of_job_id": true,
		"latest_attempt_id": true, "approval_id": true, "matrix_group_id": true,
		"fail_fast": true, "max_parallel": true,
		"attempt_count": true, "next_retry_at": true,
		"trigger_context": true,
		"outputs":         true, "resolved_outputs": true,
	}
	for name := range admission.Properties {
		if serverOwned[name] {
			t.Fatalf("JobAdmission exposes server-owned field %q", name)
		}
		if _, ok := job.Properties[name]; !ok {
			t.Fatalf("JobAdmission has field %q absent from Job", name)
		}
	}
	for name, jobSchema := range job.Properties {
		if serverOwned[name] {
			continue
		}
		admissionSchema, ok := admission.Properties[name]
		if !ok {
			t.Fatalf("JobAdmission omits client-owned field %q", name)
		}
		if name == "state" {
			stateSchema, ok := admissionSchema.(map[string]any)
			if !ok || stateSchema["type"] != "string" {
				t.Fatalf("JobAdmission state schema has unexpected shape: %#v", admissionSchema)
			}
			enum, ok := stateSchema["enum"].([]any)
			if !ok || len(enum) != 1 || enum[0] != "queued" {
				t.Fatalf("JobAdmission state must accept only the redundant initial queued state: %#v", stateSchema["enum"])
			}
			continue
		}
		if !reflect.DeepEqual(jobSchema, admissionSchema) {
			t.Fatalf("JobAdmission field %q schema drifted from Job", name)
		}
	}
	required := func(values []string) map[string]bool {
		out := make(map[string]bool, len(values))
		for _, value := range values {
			out[value] = true
		}
		return out
	}
	jobRequired := required(job.Required)
	admissionRequired := required(admission.Required)
	for name := range admissionRequired {
		if serverOwned[name] || !jobRequired[name] {
			t.Fatalf("JobAdmission requires unexpected field %q", name)
		}
	}
	for name := range jobRequired {
		if name == "state" {
			if admissionRequired[name] {
				t.Fatal("JobAdmission must keep state optional; omission means queued")
			}
			continue
		}
		if !serverOwned[name] && !admissionRequired[name] {
			t.Fatalf("JobAdmission does not require client-owned field %q", name)
		}
	}
}

func TestJobAdmissionOmitsServerOwnedEnvelopeAndPreservesImpact(t *testing.T) {
	raw := []byte(`{
		"tenant_id":"tenant","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA",
		"priority":10,"trust_tier":"trusted","handoff_mode":"cd","estimated_units":900,"idempotency_key":"github-workflow-job:org/repo:123:456:2",
		"impact":{
			"workload_id":"workload","workload_version":"1","repo":"GroepOnline/chefgroep-status",
			"head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","current_head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","freshness_ref":"refs/heads/main","tree_sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			"command":"npm test","lockfile_digest":"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc","platform":"linux/amd64",
			"policy_digest":"sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd","scan_freshness_sec":300,"execution_timeout_sec":600,"scanned_at":"2026-11-27T12:00:00Z",
			"dependency_closure":[{"name":"node","digest":"sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}],"unknown_changes":true,
			"source_event":{"event_type":"push","ref":"refs/heads/main","workflow_path":".github/workflows/ci.yml","workflow_job_id":"test","workflow_blob_sha":"cccccccccccccccccccccccccccccccccccccccc","trigger_events":["push"],"execution_semantics":"EXACT_SOURCE_EVENT","selector_state":"STATIC","selectors":[{"group":null,"labels":["chefgroep-ci-oci"]}],"target_untrusted_ephemeral":true,"capabilities":{"write_permissions":[],"permission_resolution":"JOB_EXPLICIT","permission_scope_unknown":false,"environment":false,"secret_references":[],"secrets_inherit":false,"deploy_or_host_control_language":false,"sudo_or_docker_language":false,"actions_artifact_dependency":false,"actions_artifact_step_count":0,"provenance_attestation":false},"finding_codes":[],"classification_mode":"READ_ONLY_EXACT_WORKFLOW_CLASSIFICATION_NO_ADMISSION","classification_schema_version":1,"classification_observed_at":"2026-12-10T22:00:00Z"}
		}
	}`)
	var generated JobAdmission
	if err := json.Unmarshal(raw, &generated); err != nil {
		t.Fatal(err)
	}
	converted, err := domainJobAdmissionFromGenerated(generated)
	if err != nil {
		t.Fatal(err)
	}
	if converted.ID != "" || converted.SchemaVersion != "" || converted.Revision != 0 || !converted.CreatedAt.IsZero() || !converted.UpdatedAt.IsZero() || converted.State != "" {
		t.Fatalf("admission conversion must leave server-owned envelope/state empty: %+v", converted)
	}
	if converted.Impact == nil || converted.Impact.WorkloadID != "workload" || len(converted.Impact.DependencyClosure) != 1 || converted.Impact.ScannedAt.IsZero() || converted.Impact.ExecutionTimeoutSec == nil || *converted.Impact.ExecutionTimeoutSec != 600 {
		t.Fatalf("admission impact conversion mismatch: %+v", converted.Impact)
	}
	if converted.Impact.SourceEvent == nil || converted.Impact.SourceEvent.WorkflowBlobSHA != strings.Repeat("c", 40) || converted.Impact.SourceEvent.ClassificationSchemaVersion != 1 || converted.Impact.SourceEvent.Capabilities == nil {
		t.Fatalf("admission source-event conversion mismatch: %+v", converted.Impact.SourceEvent)
	}
	if err := domain.ValidateJobImpact(converted.Impact); err != nil {
		t.Fatalf("admission source-event impact does not satisfy canonical validation: %v", err)
	}

	for _, tt := range []struct {
		name  string
		state string
		want  domain.JobState
	}{
		{"explicit queued", "queued", domain.JobQueued},
		{"non queued preserved for service rejection", "running", domain.JobRunning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var generated JobAdmission
			withState := []byte(strings.Replace(string(raw), `"idempotency_key":"github-workflow-job:org/repo:123:456:2"`, `"idempotency_key":"github-workflow-job:org/repo:123:456:2","state":"`+tt.state+`"`, 1))
			if err := json.Unmarshal(withState, &generated); err != nil {
				t.Fatal(err)
			}
			converted, err := domainJobAdmissionFromGenerated(generated)
			if err != nil {
				t.Fatal(err)
			}
			if converted.State != tt.want {
				t.Fatalf("converted state=%q want %q", converted.State, tt.want)
			}
		})
	}
}

func TestJobAdmissionRejectsUnknownAndServerOwnedFields(t *testing.T) {
	valid := []byte(`{
		"tenant_id":"tenant","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA",
		"priority":10,"trust_tier":"trusted","handoff_mode":"jit_ephemeral","estimated_units":1,"idempotency_key":"logical"
	}`)
	for _, tt := range []struct {
		name  string
		field string
	}{
		{"server owned id", `,"id":"job_01KE5Q8600YP1F1M7WM20HANKA"`},
		{"server owned revision", `,"revision":1`},
		{"unknown field", `,"unexpected":true`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw := []byte(strings.Replace(string(valid), `"idempotency_key":"logical"`, `"idempotency_key":"logical"`+tt.field, 1))
			var generated JobAdmission
			if err := json.Unmarshal(raw, &generated); err == nil {
				t.Fatalf("unknown/server-owned field %s was silently accepted", tt.field)
			}
		})
	}
	var generated JobAdmission
	if err := json.Unmarshal(valid, &generated); err != nil {
		t.Fatalf("valid admission rejected: %v", err)
	}
	if err := json.Unmarshal(append(valid, []byte(" {}")...), &generated); err == nil {
		t.Fatal("trailing JSON content was silently accepted")
	}
}

func TestCreateJobTransportPropagatesExpectedDispatchMode(t *testing.T) {
	stub := &stubJobService{item: domain.Job{Envelope: domain.Envelope{ID: "job_01KE5Q8600YP1F1M7WM20HANKA"}}, rev: 1}
	adapter := NewJobTransport(stub, 20)
	mode := ExpectedDispatchModeShadow
	dry := true
	body := JobAdmission{TenantId: "tenant-test"}

	_, err := adapter.CreateJob(context.Background(), CreateJobRequestObject{
		Params: CreateJobParams{IdempotencyKey: "idem-mode", DryRun: &dry, ExpectedDispatchMode: &mode},
		Body:   &body,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stub.lastOpts.ExpectedDispatchMode == nil || *stub.lastOpts.ExpectedDispatchMode != domain.DispatchShadow {
		t.Fatalf("expected dispatch mode propagation=%+v", stub.lastOpts.ExpectedDispatchMode)
	}
}

func TestDecisionTraceImpactRoundTripThroughGeneratedContract(t *testing.T) {
	reused := "job_01H8X6R5H6NGQP4WY3D0KZ4S05"
	trace := domain.DecisionTrace{Impact: &domain.TraceImpact{
		IdentitySHA256:   contractDigest('f'),
		Inputs:           *contractImpact(),
		ScanFresh:        true,
		ReuseDecision:    domain.ImpactReuseDropQueued,
		ReusedJobID:      &reused,
		SupersededJobIDs: []string{},
		Reason:           "reused_queued_match",
	}}
	generated, err := convertJSON[domain.DecisionTrace, DecisionTrace](trace)
	if err != nil {
		t.Fatal(err)
	}
	if generated.Impact == nil {
		t.Fatal("generated DecisionTrace contract dropped impact")
	}
	roundTrip, err := convertJSON[DecisionTrace, domain.DecisionTrace](generated)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(trace.Impact, roundTrip.Impact) {
		t.Fatalf("trace impact round trip mismatch:\n%+v\n%+v", trace.Impact, roundTrip.Impact)
	}
}
