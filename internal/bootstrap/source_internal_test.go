package bootstrap

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestKnownFieldsMatchStructJSONTags(t *testing.T) {
	cases := []struct {
		name  string
		typ   reflect.Type
		known map[string]bool
	}{
		{name: "Route", typ: reflect.TypeFor[Route](), known: routeKnownFields},
		{name: "Profile", typ: reflect.TypeFor[Profile](), known: profileKnownFields},
		{name: "RouteDefinition", typ: reflect.TypeFor[RouteDefinition](), known: routeDefinitionKnownFields},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := map[string]bool{}
			for field := range tc.typ.Fields() {
				tag := field.Tag.Get("json")
				if tag == "" || tag == "-" {
					continue
				}
				name, _, _ := strings.Cut(tag, ",")
				if name != "" {
					want[name] = true
				}
			}
			if !reflect.DeepEqual(tc.known, want) {
				t.Errorf("%s known fields mismatch:\n got: %v\nwant: %v", tc.name, tc.known, want)
			}
		})
	}
}

func TestBuildRulesDefensiveUnknownPoolCheck(t *testing.T) {
	routing := WorkflowRouting{
		SchemaVersion: 1,
		Routes: []Route{
			{
				ID:          "r1",
				Status:      "active_proven",
				TrustClass:  "untrusted_ephemeral_ci",
				RunnerGroup: "grp",
				Labels:      []string{"lbl"},
			},
		},
	}
	policy := CapacityPolicy{
		SchemaVersion: 1,
		Profiles:      map[string]Profile{"prof": {}},
		RouteDefinitions: []RouteDefinition{
			{Kind: "pool_a", Group: "grp", Labels: []string{"lbl"}},
		},
	}
	cfg := MappingConfig{
		RouteProfiles:  map[string]string{"r1": "prof"},
		StatusDispatch: map[string]string{"active_proven": "live"},
	}

	_, err := buildRules(routing, policy, cfg, map[string]string{}, time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC).UnixMilli())
	if err == nil {
		t.Fatal("buildRules succeeded with missing poolIDs entry")
	}
	importErr, ok := err.(*ImportError)
	if !ok {
		t.Fatalf("error %T is not *ImportError: %v", err, err)
	}
	if importErr.File != fileRouting || importErr.Path != "routes[0]" || importErr.Field != "pool" {
		t.Errorf("unexpected error location: %+v", importErr)
	}
	if got := poolDefinitionMetadata(policy, "nonexistent"); got != nil {
		t.Errorf("poolDefinitionMetadata(nonexistent) = %v, want nil", got)
	}
	if got := cloneExtras(nil); got != nil {
		t.Errorf("cloneExtras(nil) = %v, want nil", got)
	}
	if got := cloneExtras(map[string]any{}); got == nil || len(got) != 0 {
		t.Errorf("cloneExtras(empty) = %#v, want non-nil empty map", got)
	}
	if got := cloneAnySlice(nil); got != nil {
		t.Errorf("cloneAnySlice(nil) = %v, want nil", got)
	}
	origM := map[string]string{"a": "b"}
	origS := []string{"x", "y"}
	typed := cloneExtras(map[string]any{"m": origM, "s": origS})
	typed["m"].(map[string]string)["a"] = "changed"
	typed["s"].([]string)[0] = "changed"
	if origM["a"] != "b" || origS[0] != "x" {
		t.Errorf("typed clone mutated originals: m=%v s=%v", origM, origS)
	}
	if _, err := deterministicID(domain.KindRule, "r1", 1); err != nil {
		t.Fatalf("deterministicID unexpected error: %v", err)
	}
}
