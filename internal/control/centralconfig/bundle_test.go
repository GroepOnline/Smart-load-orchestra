package centralconfig

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestNormalizeBundleEnvelopePreservesLargeIntegers(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0).UTC()
	raw := json.RawMessage(`{"id":"bud_01ARZ3NDEKTSV4RRFFQ69G5FAV","revision":99,"limit":9007199254740993}`)
	normalized, err := NormalizeBundleEnvelope(raw, nil, 1, now)
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(normalized, &obj); err != nil {
		t.Fatal(err)
	}
	if got := string(obj["limit"]); got != "9007199254740993" {
		t.Fatalf("large integer normalized to %s", got)
	}
	if got := string(obj["revision"]); got != "1" {
		t.Fatalf("revision normalized to %s", got)
	}

	// Existing envelope preserves created_at and updates updated_at.
	existing := json.RawMessage(`{"created_at":"2026-01-01T00:00:00Z","pool_id":"polp_1","tenant_id":"t1"}`)
	updated, err := NormalizeBundleEnvelope(raw, existing, 2, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := BundleItemAlreadyApplied(updated, updated); err != nil || !ok {
		t.Fatalf("BundleItemAlreadyApplied(same) = %v, %v", ok, err)
	}
	if ok, err := BundleItemAlreadyApplied(normalized, updated); err != nil || !ok {
		t.Fatalf("BundleItemAlreadyApplied(same payload, diff rev) = %v, %v", ok, err)
	}
	if _, err := BundleItemAlreadyApplied(json.RawMessage(`{invalid`), updated); err == nil {
		t.Fatal("BundleItemAlreadyApplied should fail for invalid JSON")
	}
	if _, err := NormalizeBundleEnvelope(json.RawMessage(`{invalid`), nil, 1, now); err == nil {
		t.Fatal("expected error for invalid raw JSON")
	}
	if ExistingPoolID(existing) != "polp_1" || ExistingTenantID(existing) != "t1" {
		t.Fatalf("unexpected existing ids: pool=%q tenant=%q", ExistingPoolID(existing), ExistingTenantID(existing))
	}
	if ExistingPoolID(nil) != "" || ExistingTenantID(json.RawMessage(`{bad`)) != "" {
		t.Fatal("expected empty string on nil/bad json")
	}
}

func TestIsImportAllowedKindAndValidators(t *testing.T) {
	t.Parallel()
	if !IsImportAllowedKind(domain.KindSource) || !IsImportAllowedKind(domain.KindRule) {
		t.Fatal("expected Source and Rule to be allowed import kinds")
	}
	if IsImportAllowedKind(domain.KindJob) {
		t.Fatal("Job must not be allowed in config bundle import")
	}
	if _, err := ValidateTypedBundleItem(domain.EntityKind("unknown"), "unk_01KE5Q86002G7PT7N53C4F5A0S", json.RawMessage(`{}`)); !errors.Is(err, ErrUnprocessableBundleItem) {
		t.Fatalf("expected ErrUnprocessableBundleItem for unsupported kind, got %v", err)
	}
	if _, err := ValidateTypedBundleItem(domain.KindSecretRef, "sec_01KE5Q86002G7PT7N53C4F5A0S", json.RawMessage(`{bad`)); !errors.Is(err, ErrUnprocessableBundleItem) {
		t.Fatalf("expected ErrUnprocessableBundleItem for bad json, got %v", err)
	}

	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	sec, _ := json.Marshal(domain.SecretRef{
		ID:              "sec_01KE5Q86002G7PT7N53C4F5A0S",
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		Provider:        domain.SecretFile,
		ExternalURI:     "file:///etc/chef-bridge/secret",
		RotationVersion: 1,
		AllowedBindings: []string{"webhook"},
	})
	if _, err := ValidateTypedBundleItem(domain.KindSecretRef, "sec_01KE5Q86002G7PT7N53C4F5A0S", sec); err != nil {
		t.Fatalf("valid SecretRef failed: %v", err)
	}
	src, _ := json.Marshal(domain.Source{
		ID:            "src_01KE5Q86002G7PT7N53C4F5A0S",
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		TrustTier:     "standard",
		SecretRef:     "sec_01KE5Q86002G7PT7N53C4F5A0S",
		LabelMapping:  map[string]string{"self-hosted": "oci_arc_generic"},
	})
	if item, err := ValidateTypedBundleItem(domain.KindSource, "src_01KE5Q86002G7PT7N53C4F5A0S", src); err != nil || item.Kind != domain.KindSource {
		t.Fatalf("valid Source failed: item=%+v err=%v", item, err)
	}
	rule, _ := json.Marshal(domain.Rule{
		ID:               "rul_01KE5Q86002G7PT7N53C4F5A0S",
		SchemaVersion:    domain.SchemaV1,
		Revision:         1,
		CreatedAt:        now,
		UpdatedAt:        now,
		When:             map[string]any{"repository": "GroepOnline/app"},
		Then:             map[string]any{"dispatch_mode": "shadow"},
		PoolID:           "polp_01KE5Q86002G7PT7N53C4F5A0S",
		ApplyProfile:     "prf_01KE5Q8600YP1F1M7WM20HANKA",
		AllowedIsolation: []string{"oci_arc_partial_pod"},
		Weights:          map[string]float64{},
		PsiThresholds:    map[string]float64{},
	})
	if item, err := ValidateTypedBundleItem(domain.KindRule, "rul_01KE5Q86002G7PT7N53C4F5A0S", rule); err != nil || item.Rule == nil {
		t.Fatalf("valid Rule failed: item=%+v err=%v", item, err)
	}
}
