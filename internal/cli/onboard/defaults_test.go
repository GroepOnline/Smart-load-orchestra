package onboard

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func stubReader(responses map[string]string, errs map[string]error) ReadFunc {
	return func(_ context.Context, path string) ([]byte, error) {
		if err, ok := errs[path]; ok {
			return nil, err
		}
		raw, ok := responses[path]
		if !ok {
			return nil, errors.New("unexpected path " + path)
		}
		return []byte(raw), nil
	}
}

func TestResolveJobDefaultsSuccess(t *testing.T) {
	read := stubReader(map[string]string{
		"/v1/control/whoami":   `{"subject":"op-1","scopes":["control:write"]}`,
		"/v1/control/pools":    `{"items":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S","name":"oci_arc_generic"}]}`,
		"/v1/control/profiles": `{"items":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA"}]}`,
		"/v1/control/sources":  `{"items":[{"id":"src_01KE5Q86002G7PT7N53C4F5A0S","trust_tier":"trusted"}]}`,
	}, nil)

	got, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{
		Priority:       5,
		TrustTier:      "standard",
		HandoffMode:    "jit_ephemeral",
		EstimatedUnits: 2,
	})
	if err != nil {
		t.Fatalf("ResolveJobDefaults err=%v", err)
	}
	if got.TenantID != "op-1" || got.PoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" ||
		got.ProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKA" || got.SourceID != "src_01KE5Q86002G7PT7N53C4F5A0S" {
		t.Fatalf("unexpected resolved defaults: %+v", got)
	}
	if got.TrustTier != "trusted" {
		t.Fatalf("trust_tier = %q, want source trust_tier %q", got.TrustTier, "trusted")
	}
}

func TestResolveJobDefaultsRespectsExplicitFlags(t *testing.T) {
	read := stubReader(map[string]string{
		"/v1/control/sources": `{"items":[{"id":"src_01KE5Q86002G7PT7N53C4F5A0S","trust_tier":"trusted"}]}`,
	}, nil)

	got, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{
		TenantID:         "explicit-tenant",
		PoolID:           "polp_01KE5Q86002G7PT7N53C4F5A0S",
		ProfileID:        "prf_01KE5Q8600YP1F1M7WM20HANKA",
		TrustTier:        "restricted",
		TrustTierChanged: true,
		HandoffMode:      "jit_ephemeral",
		EstimatedUnits:   1,
		BudgetID:         "bud_01KE5Q86002G7PT7N53C4F5A0S",
	})
	if err != nil {
		t.Fatalf("ResolveJobDefaults err=%v", err)
	}
	if got.TenantID != "explicit-tenant" || got.TrustTier != "restricted" || got.BudgetID != "bud_01KE5Q86002G7PT7N53C4F5A0S" {
		t.Fatalf("explicit inputs were overwritten: %+v", got)
	}
}

func TestResolveJobDefaultsFailClosedOnZeroOrAmbiguous(t *testing.T) {
	t.Run("zero pools", func(t *testing.T) {
		read := stubReader(map[string]string{
			"/v1/control/pools": `{"items":[]}`,
		}, nil)
		_, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{TenantID: "t1"})
		if err == nil || !strings.Contains(err.Error(), "none found") || !strings.Contains(err.Error(), "--pool-id") {
			t.Fatalf("want fail-closed zero pools error, got %v", err)
		}
	})

	t.Run("ambiguous pools across pages", func(t *testing.T) {
		read := stubReader(map[string]string{
			"/v1/control/pools":           `{"items":[{"id":"polp_1","name":"alpha"}],"next_cursor":"c2"}`,
			"/v1/control/pools?cursor=c2": `{"items":[{"id":"polp_2","name":"beta"}]}`,
		}, nil)
		_, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{TenantID: "t1"})
		if err == nil || !strings.Contains(err.Error(), "ambiguous") || !strings.Contains(err.Error(), "polp_1 (alpha)") || !strings.Contains(err.Error(), "polp_2 (beta)") {
			t.Fatalf("want ambiguous pool error with candidates, got %v", err)
		}
	})

	t.Run("empty whoami subject", func(t *testing.T) {
		read := stubReader(map[string]string{
			"/v1/control/whoami": `{"subject":""}`,
		}, nil)
		_, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{})
		if err == nil || !strings.Contains(err.Error(), "--tenant-id") {
			t.Fatalf("want tenant-id error, got %v", err)
		}
	})

	t.Run("whoami error", func(t *testing.T) {
		read := stubReader(nil, map[string]error{"/v1/control/whoami": errors.New("401 unauthorized")})
		_, err := ResolveJobDefaults(context.Background(), read, JobDefaultInputs{})
		if err == nil || !strings.Contains(err.Error(), "401 unauthorized") {
			t.Fatalf("want propagated error, got %v", err)
		}
	})
}

func TestBuildJobTemplate(t *testing.T) {
	read := stubReader(map[string]string{
		"/v1/control/whoami":   `{"subject":"op-1"}`,
		"/v1/control/pools":    `{"items":[{"id":"polp_01KE5Q86002G7PT7N53C4F5A0S"}]}`,
		"/v1/control/profiles": `{"items":[{"id":"prf_01KE5Q8600YP1F1M7WM20HANKA"}]}`,
		"/v1/control/sources":  `{"items":[{"id":"src_01KE5Q86002G7PT7N53C4F5A0S"}]}`,
	}, nil)

	raw, err := BuildJobTemplate(context.Background(), read, JobDefaultInputs{
		Priority:       0,
		TrustTier:      "standard",
		HandoffMode:    "jit_ephemeral",
		EstimatedUnits: 1,
		BudgetID:       "bud_01KE5Q86002G7PT7N53C4F5A0S",
	})
	if err != nil {
		t.Fatalf("BuildJobTemplate err=%v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("invalid template JSON: %v\n%s", err, raw)
	}
	if doc["tenant_id"] != "op-1" || doc["pool_id"] != "polp_01KE5Q86002G7PT7N53C4F5A0S" ||
		doc["profile_id"] != "prf_01KE5Q8600YP1F1M7WM20HANKA" || doc["source_id"] != "src_01KE5Q86002G7PT7N53C4F5A0S" ||
		doc["budget_id"] != "bud_01KE5Q86002G7PT7N53C4F5A0S" {
		t.Fatalf("unexpected template doc: %+v", doc)
	}
}

func TestExtractConfigExportETag(t *testing.T) {
	etag, err := ExtractConfigExportETag(`"rev-4"`, []byte(`{"resources":[]}`))
	if err != nil || etag != `"rev-4"` {
		t.Fatalf("header etag = (%q, %v), want \"rev-4\"", etag, err)
	}

	etag, err = ExtractConfigExportETag("", []byte(`{"resources":[{"id":"pol_00000000000000000000000000","revision":3}]}`))
	if err != nil || etag != `"rev-3"` {
		t.Fatalf("body fallback etag = (%q, %v), want \"rev-3\"", etag, err)
	}

	if _, err := ExtractConfigExportETag("", []byte(`{"resources":[]}`)); err == nil {
		t.Fatal("expected error when neither header nor PlatformPolicy revision is present")
	}

	if _, err := ExtractConfigExportETag("", []byte(`not-json`)); err == nil {
		t.Fatal("expected error on invalid export JSON")
	}
}
