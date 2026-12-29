package policy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeRouteInventoryFixture(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "workflow-routing.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func validRouteInventoryFixture() string {
	return `{
		"schema_version":1,
		"observed_at":"2026-12-10",
		"routes":[{
			"id":"generic-private-ci",
			"status":"active_proven",
			"plane_id":"oci-ci-arc",
			"trust_class":"untrusted_ephemeral_ci",
			"repositories":["GroepOnline/example"],
			"runner_group":"chefgroep-ci-ephemeral",
			"labels":["chefgroep-ci-oci"]
		}]
	}`
}

func TestLoadDirectRouteInventoryMirrorsCIRunnersContract(t *testing.T) {
	inventory, err := LoadDirectRouteInventory(writeRouteInventoryFixture(t, validRouteInventoryFixture()))
	if err != nil {
		t.Fatal(err)
	}
	route, reason := inventory.DirectRouteForRepo("groeponline/EXAMPLE")
	if reason != "" || route.ID != "generic-private-ci" || route.TrustClass != "untrusted_ephemeral_ci" {
		t.Fatalf("route=%+v reason=%q", route, reason)
	}
}

func TestLoadDirectRouteInventoryFailClosedValidation(t *testing.T) {
	valid := validRouteInventoryFixture()
	cases := map[string]string{
		"schema drift":       strings.Replace(valid, `"schema_version":1`, `"schema_version":2`, 1),
		"observed drift":     strings.Replace(valid, `"observed_at":"2026-12-10"`, `"observed_at":"2026-12-10T00:00:00Z"`, 1),
		"empty repositories": strings.Replace(valid, `"repositories":["GroepOnline/example"]`, `"repositories":[]`, 1),
		"duplicate repo":     strings.Replace(valid, `"repositories":["GroepOnline/example"]`, `"repositories":["GroepOnline/example","groeponline/example"]`, 1),
		"trailing data":      valid + `{}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadDirectRouteInventory(writeRouteInventoryFixture(t, body)); err == nil {
				t.Fatalf("%s accepted", name)
			}
		})
	}
}

func TestDirectRouteForRepoBlockedDecisions(t *testing.T) {
	inventory, err := LoadDirectRouteInventory(writeRouteInventoryFixture(t, validRouteInventoryFixture()))
	if err != nil {
		t.Fatal(err)
	}
	if _, reason := inventory.DirectRouteForRepo("GroepOnline/missing"); reason != "route_not_in_inventory" {
		t.Fatalf("missing reason=%q", reason)
	}
	inventory.Routes[0].Status = "configured_unproven"
	if _, reason := inventory.DirectRouteForRepo("GroepOnline/example"); reason != "route_not_active_proven" {
		t.Fatalf("inactive reason=%q", reason)
	}
	inventory.Routes[0].Status = RouteStatusActiveProven
	inventory.Routes = append(inventory.Routes, inventory.Routes[0])
	inventory.Routes[1].ID = "fallback"
	if _, reason := inventory.DirectRouteForRepo("GroepOnline/example"); reason != "route_ambiguous" {
		t.Fatalf("ambiguous reason=%q", reason)
	}
}
