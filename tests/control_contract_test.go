package tests

import (
	"encoding/json"
	"slices"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestControlSchemaWriteContract(t *testing.T) {
	doc := loadControlContract(t)
	put := doc.Paths["/v1/control/schemas/{kind}"]["put"]
	headers := map[string]bool{}
	for _, p := range put.Parameters {
		if p.In == "header" {
			headers[p.Name] = p.Required
		}
	}
	for _, name := range []string{"If-Match", "If-None-Match"} {
		if required, exists := headers[name]; !exists || required {
			t.Errorf("%s must be declared and individually optional", name)
		}
	}
	for _, status := range []string{"200", "201", "400", "412", "428"} {
		if _, exists := put.Responses[status]; !exists {
			t.Errorf("PutSchema missing response %s", status)
		}
	}
}

func TestControlSystemAdmissionLifecycleContract(t *testing.T) {
	doc := loadControlContract(t)
	for _, step := range []struct{ path, method string }{
		{"/v1/control/systems/{id}/approve", "post"},
		{"/v1/control/systems/{id}/reject", "post"},
	} {
		op, exists := doc.Paths[step.path][step.method]
		if !exists {
			t.Fatalf("%s %s missing", step.method, step.path)
		}
		idempotencyRequired := false
		ifMatchRequired := false
		for _, param := range op.Parameters {
			if param.Name == "Idempotency-Key" && param.In == "header" && param.Required {
				idempotencyRequired = true
			}
			if param.Name == "If-Match" && param.In == "header" && param.Required {
				ifMatchRequired = true
			}
		}
		if !idempotencyRequired {
			t.Errorf("%s %s does not require Idempotency-Key", step.method, step.path)
		}
		if !ifMatchRequired {
			t.Errorf("%s %s does not require If-Match", step.method, step.path)
		}
		response := op.Responses["202"]
		if ref := response.Content["application/json"].Schema.Ref; ref != "#/components/schemas/Accepted" {
			t.Errorf("%s %s 202 uses %q; want Accepted", step.method, step.path, ref)
		}
		for _, status := range []string{"412", "428"} {
			if _, exists := op.Responses[status]; !exists {
				t.Errorf("%s %s missing conditional response %s", step.method, step.path, status)
			}
		}
	}
}

func TestControlSyncProposalCanBeFollowed(t *testing.T) {
	doc := loadControlContract(t)
	proposal := doc.Components.Schemas["SyncProposal"]
	if !slices.Contains(proposal.Required, "id") || proposal.Properties["id"].Type != "string" {
		t.Error("SyncProposal must return a required string ID")
	}
	for _, step := range []struct{ path, method, status string }{
		{"/v1/control/pricing/sync", "post", "202"},
		{"/v1/control/sync-proposals/{id}", "get", "200"},
		{"/v1/control/sync-proposals/{id}/approve", "post", "200"},
		{"/v1/control/sync-proposals/{id}/reject", "post", "200"},
	} {
		response := doc.Paths[step.path][step.method].Responses[step.status]
		if ref := response.Content["application/json"].Schema.Ref; ref != "#/components/schemas/SyncProposal" {
			t.Errorf("%s %s %s uses %q; want SyncProposal", step.method, step.path, step.status, ref)
		}
	}
}

// TestBootstrapRunnerLimits checks the runner limits the code reads from the
// bootstrap PlatformPolicy: burst_body is fixed at 100 MiB; node_response_body
// and command_output_drain are Class-C data, so only their shape and positive
// values are pinned.
func TestBootstrapRunnerLimits(t *testing.T) {
	var policy struct {
		Limits []struct {
			Name  string `json:"name"`
			Value int64  `json:"value"`
			Unit  string `json:"unit"`
		} `json:"limits"`
	}
	if err := json.Unmarshal(readFile(t, "../configs/bootstrap/platform-policy.json"), &policy); err != nil {
		t.Fatal(err)
	}
	exact := map[string]struct {
		value int64
		unit  string
	}{
		"burst_body":                           {value: 100 * 1024 * 1024, unit: "bytes"},
		"node_response_body":                   {unit: "bytes"},
		"command_output_drain":                 {unit: "milliseconds"},
		"artifact_upload_timeout":              {unit: "milliseconds"},
		"job_cancellation_max_attempts":        {unit: "attempts"},
		"valkey_cluster_state_reload_interval": {unit: "milliseconds"},
		"valkey_cluster_max_redirects":         {unit: "attempts"},
		"valkey_cluster_retry_min_backoff":     {unit: "milliseconds"},
		"valkey_cluster_retry_max_backoff":     {unit: "milliseconds"},
	}
	counts := map[string]int{}
	for _, limit := range policy.Limits {
		want, ok := exact[limit.Name]
		if !ok {
			continue
		}
		counts[limit.Name]++
		if limit.Unit != want.unit || limit.Value < 1 || (want.value != 0 && limit.Value != want.value) {
			t.Errorf("%s = %d %s; want a positive %s count (exactly %d when non-zero)",
				limit.Name, limit.Value, limit.Unit, want.unit, want.value)
		}
	}
	for name := range exact {
		if counts[name] != 1 {
			t.Errorf("found %d %s limits; want 1", counts[name], name)
		}
	}
}

// TestBootstrapValkeyClusterConfigParity verifies that the Class-C Valkey
// Cluster reload/retry/backoff parameters in configs/bootstrap/platform-policy.json
// and configs/relay.json are consistent and obey backoff and failover bounds.
func TestBootstrapValkeyClusterConfigParity(t *testing.T) {
	var policy struct {
		FailoverBudgetMS int64 `json:"failover_budget_ms"`
		Limits           []struct {
			Name  string `json:"name"`
			Value int64  `json:"value"`
			Unit  string `json:"unit"`
		} `json:"limits"`
	}
	if err := json.Unmarshal(readFile(t, "../configs/bootstrap/platform-policy.json"), &policy); err != nil {
		t.Fatal(err)
	}
	var relayCfg struct {
		ValkeyCluster struct {
			StateReloadIntervalMS int64 `json:"state_reload_interval_ms"`
			MaxRedirects          int64 `json:"max_redirects"`
			RetryMinBackoffMS     int64 `json:"retry_min_backoff_ms"`
			RetryMaxBackoffMS     int64 `json:"retry_max_backoff_ms"`
		} `json:"valkey_cluster"`
	}
	if err := json.Unmarshal(readFile(t, "../configs/relay.json"), &relayCfg); err != nil {
		t.Fatal(err)
	}
	byName := map[string]int64{}
	for _, l := range policy.Limits {
		byName[l.Name] = l.Value
	}
	if byName["valkey_cluster_retry_max_backoff"] < byName["valkey_cluster_retry_min_backoff"] {
		t.Fatalf("valkey_cluster_retry_max_backoff (%d) < valkey_cluster_retry_min_backoff (%d)",
			byName["valkey_cluster_retry_max_backoff"], byName["valkey_cluster_retry_min_backoff"])
	}
	if byName["valkey_cluster_state_reload_interval"] > policy.FailoverBudgetMS {
		t.Fatalf("valkey_cluster_state_reload_interval (%d) > failover_budget_ms (%d)",
			byName["valkey_cluster_state_reload_interval"], policy.FailoverBudgetMS)
	}
	vc := relayCfg.ValkeyCluster
	if vc.StateReloadIntervalMS != byName["valkey_cluster_state_reload_interval"] ||
		vc.MaxRedirects != byName["valkey_cluster_max_redirects"] ||
		vc.RetryMinBackoffMS != byName["valkey_cluster_retry_min_backoff"] ||
		vc.RetryMaxBackoffMS != byName["valkey_cluster_retry_max_backoff"] {
		t.Fatalf("relay.json valkey_cluster=%+v diverges from platform-policy.json limits=%v", vc, byName)
	}
}

type controlContract struct {
	Paths map[string]map[string]struct {
		Parameters []struct {
			Name     string `yaml:"name"`
			In       string `yaml:"in"`
			Required bool   `yaml:"required"`
		} `yaml:"parameters"`
		Responses map[string]struct {
			Content map[string]struct {
				Schema struct {
					Ref string `yaml:"$ref"`
				} `yaml:"schema"`
			} `yaml:"content"`
		} `yaml:"responses"`
	} `yaml:"paths"`
	Components struct {
		Schemas map[string]struct {
			Required   []string `yaml:"required"`
			Properties map[string]struct {
				Type string `yaml:"type"`
			} `yaml:"properties"`
		} `yaml:"schemas"`
	} `yaml:"components"`
}

func loadControlContract(t *testing.T) controlContract {
	t.Helper()
	var doc controlContract
	if err := yaml.Unmarshal(readFile(t, "../api/openapi/control-v1.yaml"), &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}
