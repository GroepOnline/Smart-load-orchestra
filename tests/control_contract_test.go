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

func TestBootstrapBurstBodyLimit(t *testing.T) {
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
	count := 0
	for _, limit := range policy.Limits {
		if limit.Name == "burst_body" {
			count++
			if limit.Value != 100*1024*1024 || limit.Unit != "bytes" {
				t.Errorf("burst_body = %d %s; want 100 MiB in bytes", limit.Value, limit.Unit)
			}
		}
	}
	if count != 1 {
		t.Errorf("found %d burst_body limits; want 1", count)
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
