package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
)

const schemaRoot = "https://schemas.chefgroep.online/build-exec/v1/"

var schemaNames = []string{
	"adapter-type", "approval", "attempt", "budget", "cache-store", "decision-trace", "event",
	"exclusive-lease", "execution-profile", "job", "platform-policy", "pool", "rate-card",
	"registration", "rule", "secret-ref", "source", "system", "tenant-quota", "webhook-destination",
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestBootstrapConfigsValidateAgainstSchemas(t *testing.T) {
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	schemaFiles, err := filepath.Glob("../schemas/*.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var present []string
	for _, path := range schemaFiles {
		name := strings.TrimSuffix(filepath.Base(path), ".schema.json")
		present = append(present, name)
		var meta struct {
			Draft string `json:"$schema"`
			ID    string `json:"$id"`
		}
		raw := readFile(t, path)
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		if meta.Draft != "https://json-schema.org/draft/2020-12/schema" || meta.ID != schemaRoot+name+".schema.json" {
			t.Fatalf("%s: invalid draft or id: %+v", path, meta)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err := compiler.AddResource(meta.ID, doc); err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(present, schemaNames) {
		t.Fatalf("schema set = %v; want %v", present, schemaNames)
	}
	compiled := map[string]*jsonschema.Schema{}
	for _, name := range schemaNames {
		schema, err := compiler.Compile(schemaRoot + name + ".schema.json")
		if err != nil {
			t.Fatal(err)
		}
		compiled[name] = schema
	}
	configs, err := filepath.Glob("../configs/bootstrap/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(configs, filepath.Join("..", "configs", "bootstrap", "platform-policy.json")) {
		t.Fatal("PlatformPolicy bootstrap is required")
	}
	for _, path := range configs {
		raw := readFile(t, path)
		name := strings.TrimSuffix(filepath.Base(path), ".json")
		schema, ok := compiled[name]
		if !ok {
			t.Fatalf("%s: bootstrap has no matching schema", path)
		}
		value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		if err := schema.Validate(value); err != nil {
			t.Errorf("%s: %v", path, err)
		}
		if name == "platform-policy" {
			var policy leaseTimers
			if err := json.Unmarshal(raw, &policy); err != nil {
				t.Fatal(err)
			}
			if err := policy.validate(); err != nil {
				t.Errorf("%s: %v", path, err)
			}
		}
	}
	valid := readFile(t, "testdata/system-online.json")
	if err := compiled["system"].Validate(decodeJSON(t, valid)); err != nil {
		t.Fatal(err)
	}
	invalid := bytes.Replace(valid, []byte(`"online"`), []byte(`"active"`), 1)
	if err := compiled["system"].Validate(decodeJSON(t, invalid)); err == nil {
		t.Fatal("historical System.status active was accepted")
	}
}

func decodeJSON(t *testing.T, data []byte) any {
	t.Helper()
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return value
}

type leaseTimers struct {
	Heartbeat int64 `json:"heartbeat_interval_ms"`
	Accept    int64 `json:"accept_ttl_ms"`
	Running   int64 `json:"running_lease_ttl_ms"`
	Failover  int64 `json:"failover_budget_ms"`
}

func (p leaseTimers) validate() error {
	if p.Heartbeat <= 0 || p.Failover < 0 {
		return fmt.Errorf("heartbeat and failover budgets must be valid")
	}
	if p.Accept < p.Failover || p.Accept-p.Failover < p.Heartbeat {
		return fmt.Errorf("accept_ttl_ms must cover failover_budget_ms + heartbeat_interval_ms")
	}
	if p.Running < p.Failover || (p.Running-p.Failover)/3 < p.Heartbeat {
		return fmt.Errorf("running_lease_ttl_ms must cover failover_budget_ms + 3 * heartbeat_interval_ms")
	}
	return nil
}

func TestLeaseTimerBoundaries(t *testing.T) {
	for _, tt := range []struct {
		timers    leaseTimers
		wantError bool
	}{
		{leaseTimers{5000, 20000, 45000, 15000}, false},
		{leaseTimers{5000, 20000, 30000, 15000}, false},
		{leaseTimers{5000, 19999, 30000, 15000}, true},
		{leaseTimers{5000, 20000, 29999, 15000}, true},
		{leaseTimers{1, 1, 3, 0}, false},
		{leaseTimers{1, 1, 2, 0}, true},
		{leaseTimers{2, 3, 7, 1}, false},
		{leaseTimers{2, 3, 6, 1}, true},
		{leaseTimers{0, 20000, 45000, 15000}, true},
		{leaseTimers{5000, 20000, 45000, -1}, true},
		{leaseTimers{math.MaxInt64/3 + 1, math.MaxInt64/3 + 1, 1, 0}, true},
		{leaseTimers{math.MaxInt64/3 + 1, math.MaxInt64/3 + 1, math.MaxInt64, 0}, true},
		{leaseTimers{math.MaxInt64, math.MaxInt64, math.MaxInt64, 1}, true},
	} {
		if err := tt.timers.validate(); (err != nil) != tt.wantError {
			t.Errorf("%+v: %v, want error %v", tt.timers, err, tt.wantError)
		}
	}
}

func TestNodeFrameWebSocketContract(t *testing.T) {
	var doc map[string]any
	if err := yaml.Unmarshal(readFile(t, "../api/openapi/node-v1.yaml"), &doc); err != nil {
		t.Fatal(err)
	}
	paths := doc["paths"].(map[string]any)
	channel := paths["/v1/node/{sysId}/channel"].(map[string]any)["get"].(map[string]any)
	websocket := channel["x-websocket"].(map[string]any)
	messageSchema := websocket["messageSchema"].(map[string]any)
	if messageSchema["$ref"] != "#/components/schemas/NodeFrame" {
		t.Fatalf("channel x-websocket messageSchema = %v", messageSchema["$ref"])
	}
	schemas := doc["components"].(map[string]any)["schemas"].(map[string]any)
	frame, ok := schemas["NodeFrame"].(map[string]any)
	if !ok {
		t.Fatal("NodeFrame schema missing")
	}
	properties := frame["properties"].(map[string]any)
	if frame["type"] != "object" || len(properties) != 3 {
		t.Fatalf("NodeFrame contract drifted: type=%v properties=%v", frame["type"], properties)
	}
	for _, field := range []string{"type", "sequence", "payload"} {
		if _, ok := properties[field]; !ok {
			t.Errorf("NodeFrame.%s missing", field)
		}
	}
}

func TestOpenAPISchemaParity(t *testing.T) {
	seen := map[string][]string{}
	for _, name := range []string{"control", "node", "telemetry"} {
		t.Run(name, func(t *testing.T) {
			var doc struct {
				Version    string `yaml:"openapi"`
				Components struct {
					Schemas map[string]map[string]any `yaml:"schemas"`
				} `yaml:"components"`
			}
			if err := yaml.Unmarshal(readFile(t, "../api/openapi/"+name+"-v1.yaml"), &doc); err != nil {
				t.Fatal(err)
			}
			if doc.Version != "3.1.2" {
				t.Fatalf("OpenAPI %s", doc.Version)
			}
			for _, schema := range schemaNames {
				var def map[string]any
				if err := json.Unmarshal(readFile(t, "../schemas/"+schema+".schema.json"), &def); err != nil {
					t.Fatal(err)
				}
				title, _ := def["title"].(string)
				embedded, ok := doc.Components.Schemas[title]
				if !ok {
					switch schema {
					case "attempt", "registration":
						if name == "node" {
							t.Errorf("missing schema %s in Node", title)
						}
					case "event":
						if name == "telemetry" {
							t.Errorf("missing schema %s in Telemetry", title)
						}
					default:
						if name == "control" {
							t.Errorf("missing schema %s in Control", title)
						}
					}
					continue
				}
				seen[schema] = append(seen[schema], name)
				delete(def, "title")
				delete(def, "$schema")
				delete(def, "$id")
				want, err := json.Marshal(def)
				if err != nil {
					t.Fatal(err)
				}
				got, err := json.Marshal(embedded)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(want, got) {
					t.Errorf("embedded %s diverges from its JSON schema", title)
				}
			}
		})
	}
	for _, schema := range schemaNames {
		if len(seen[schema]) == 0 {
			t.Errorf("schema %s is missing from all OpenAPI specs", schema)
		}
	}
}
