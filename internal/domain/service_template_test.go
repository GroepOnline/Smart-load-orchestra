package domain_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

const (
	testPostgresImg = "ghcr.io/groeponline/postgres@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	testValkeyImg   = "ghcr.io/groeponline/valkey@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	testULID        = "01J00000000000000000000001"
)

func validServiceTemplates() map[string]domain.ServiceTemplate {
	pids := int64(64)
	return map[string]domain.ServiceTemplate{
		"postgres-16": {
			Image: testPostgresImg,
			Env:   map[string]string{"POSTGRES_PASSWORD": "test"},
			Ports: []int{5432},
			Readiness: &domain.ServiceReadinessProbe{
				Port:           5432,
				InitialDelayMs: 100,
				IntervalMs:     250,
				TimeoutMs:      15000,
			},
			Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20},
			PidsLimit: &pids,
		},
		"valkey-8": {
			Image:     testValkeyImg,
			Ports:     []int{6379},
			Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
		},
	}
}

func baseExecutionProfile() domain.ExecutionProfile {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	return domain.ExecutionProfile{
		ID:                      "prf_" + testULID,
		SchemaVersion:           domain.SchemaV1,
		Revision:                1,
		CreatedAt:               now,
		UpdatedAt:               now,
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {"image": testPostgresImg}},
		DefaultResources:        domain.Resources{CPUMillis: 2000, MemoryBytes: 1 << 30},
		TimeoutSec:              600,
		CachePolicy:             "none",
		AllowedSecretRefs:       []string{},
		ServiceTemplates:        validServiceTemplates(),
	}
}

func baseWorkloadJob() domain.Job {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	return domain.Job{
		ID:             "job_" + testULID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "tenant-1",
		PoolID:         "polp_" + testULID,
		SourceID:       "src_" + testULID,
		ProfileID:      "prf_" + testULID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "idem-svc-1",
		State:          domain.JobQueued,
		ServiceRefs:    []string{"postgres-16", "valkey-8"},
	}
}

func TestExecutionProfileServiceTemplatesValidation(t *testing.T) {
	t.Parallel()
	valid := baseExecutionProfile()
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid ExecutionProfile rejected: %v", err)
	}

	cases := map[string]func(*domain.ExecutionProfile){
		"unpinned image tag": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["postgres-16"]
			tpl.Image = "ghcr.io/groeponline/postgres:16"
			p.ServiceTemplates["postgres-16"] = tpl
		},
		"invalid template name": func(p *domain.ExecutionProfile) {
			p.ServiceTemplates["Bad_Name"] = p.ServiceTemplates["valkey-8"]
		},
		"empty ports": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["valkey-8"]
			tpl.Ports = nil
			p.ServiceTemplates["valkey-8"] = tpl
		},
		"duplicate port": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["valkey-8"]
			tpl.Ports = []int{6379, 6379}
			p.ServiceTemplates["valkey-8"] = tpl
		},
		"out of range port": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["valkey-8"]
			tpl.Ports = []int{70000}
			p.ServiceTemplates["valkey-8"] = tpl
		},
		"readiness port not declared": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["postgres-16"]
			tpl.Readiness = &domain.ServiceReadinessProbe{Port: 5433}
			p.ServiceTemplates["postgres-16"] = tpl
		},
		"invalid env var name": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["postgres-16"]
			tpl.Env = map[string]string{"BAD-KEY": "1"}
			p.ServiceTemplates["postgres-16"] = tpl
		},
		"zero cpu quota": func(p *domain.ExecutionProfile) {
			tpl := p.ServiceTemplates["valkey-8"]
			tpl.Resources.CPUMillis = 0
			p.ServiceTemplates["valkey-8"] = tpl
		},
		"non-positive pids_limit": func(p *domain.ExecutionProfile) {
			zero := int64(0)
			tpl := p.ServiceTemplates["valkey-8"]
			tpl.PidsLimit = &zero
			p.ServiceTemplates["valkey-8"] = tpl
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := baseExecutionProfile()
			mutate(&p)
			if err := p.Validate(); err == nil {
				t.Fatalf("%s: expected validation error, got nil", name)
			}
		})
	}
}

func TestJobServiceRefsAndCrossValidation(t *testing.T) {
	t.Parallel()
	job := baseWorkloadJob()
	if err := job.Validate(); err != nil {
		t.Fatalf("valid Job rejected: %v", err)
	}

	dupJob := baseWorkloadJob()
	dupJob.ServiceRefs = []string{"postgres-16", "postgres-16"}
	if err := dupJob.Validate(); err == nil {
		t.Fatal("expected duplicate service_refs to fail validation")
	}

	badRefJob := baseWorkloadJob()
	badRefJob.ServiceRefs = []string{"INVALID"}
	if err := badRefJob.Validate(); err == nil {
		t.Fatal("expected invalid service_refs syntax to fail validation")
	}

	templates := validServiceTemplates()
	if err := domain.ValidateJobServiceRefs(job.ServiceRefs, templates); err != nil {
		t.Fatalf("ValidateJobServiceRefs valid failed: %v", err)
	}

	if err := domain.ValidateJobServiceRefs([]string{"unknown-svc"}, templates); err == nil || !strings.Contains(err.Error(), "unknown-svc") {
		t.Fatalf("expected unknown service template error, got %v", err)
	}

	colliding := validServiceTemplates()
	colliding["postgres-alt"] = domain.ServiceTemplate{
		Image:     testPostgresImg,
		Ports:     []int{5432},
		Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
	}
	if err := domain.ValidateJobServiceRefs([]string{"postgres-16", "postgres-alt"}, colliding); err == nil || !strings.Contains(err.Error(), "5432") {
		t.Fatalf("expected loopback port 5432 collision error, got %v", err)
	}
}

func TestServiceSchemasValidateAndPreserveAdditionalPropertiesFalse(t *testing.T) {
	t.Parallel()
	compile := func(rel string) *jsonschema.Schema {
		t.Helper()
		abs, err := filepath.Abs(rel)
		if err != nil {
			t.Fatalf("abs %s: %v", rel, err)
		}
		c := jsonschema.NewCompiler()
		sch, err := c.Compile("file://" + abs)
		if err != nil {
			t.Fatalf("compile %s: %v", rel, err)
		}
		return sch
	}

	prfSchema := compile("../../schemas/execution-profile.schema.json")
	jobSchema := compile("../../schemas/job.schema.json")

	prfRaw, _ := json.Marshal(baseExecutionProfile())
	var prfObj map[string]any
	_ = json.Unmarshal(prfRaw, &prfObj)
	if err := prfSchema.Validate(prfObj); err != nil {
		t.Fatalf("execution-profile.schema.json rejected valid profile: %v", err)
	}
	prfObj["unexpected_field"] = true
	if err := prfSchema.Validate(prfObj); err == nil {
		t.Fatal("execution-profile.schema.json failed to reject unknown root property")
	}

	jobRaw, _ := json.Marshal(baseWorkloadJob())
	var jobObj map[string]any
	_ = json.Unmarshal(jobRaw, &jobObj)
	if err := jobSchema.Validate(jobObj); err != nil {
		t.Fatalf("job.schema.json rejected valid job with service_refs: %v", err)
	}
	jobObj["unexpected_field"] = true
	if err := jobSchema.Validate(jobObj); err == nil {
		t.Fatal("job.schema.json failed to reject unknown root property")
	}
}

func TestExecutionProfileServiceTemplatesFirstErrorPrecedence(t *testing.T) {
	p := baseExecutionProfile()
	tpl := p.ServiceTemplates["postgres-16"]
	tpl.Image = "unpinned"
	tpl.Resources.CPUMillis = 0
	tpl.Ports = nil
	tpl.Env = map[string]string{"BAD-KEY": "1"}
	p.ServiceTemplates = map[string]domain.ServiceTemplate{"postgres-16": tpl}
	assertField := func(want string) {
		t.Helper()
		p.ServiceTemplates["postgres-16"] = tpl
		err := p.Validate()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("got %v, want field %q", err, want)
		}
	}
	assertField("service_templates.postgres-16.image")
	tpl.Image = testPostgresImg
	assertField("service_templates.postgres-16.resources")
	tpl.Resources.CPUMillis = 1000
	assertField("service_templates.postgres-16.ports")
	tpl.Ports = []int{5432}
	assertField("service_templates.postgres-16.env")
}
