package domain_test

import (
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func baseValidSource() domain.Source {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	return domain.Source{
		ID:              "src_01H2XCEJQTF2NBREXX3VQJHP41",
		SchemaVersion:   domain.SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		TrustTier:       "trusted",
		SecretRef:       "sec_01H2XCEJQTF2NBREXX3VQJHP41",
		CronPriorityCap: 5,
		LabelMapping:    map[string]string{},
	}
}

func TestValidateSourceBackwardCompatibilityAndExtensions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		mutate  func(*domain.Source)
		wantErr bool
	}{
		{name: "legacy source with single secret_ref", mutate: func(*domain.Source) {}},
		{
			name: "extended source with secret_refs tenant_id scheme and ingest_mapping",
			mutate: func(s *domain.Source) {
				s.SecretRef = ""
				s.SecretRefs = []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41", "sec_01H2XCEJQTF2NBREXX3VQJHP42"}
				s.TenantID = "ten_01H2XCEJQTF2NBREXX3VQJHP41"
				s.SignatureScheme = domain.WebhookSignatureLinear
				s.ReplayToleranceSec = 300
				s.IngestMapping = &domain.SourceIngestMapping{
					Vendor:       domain.WebhookVendorLinear,
					SourceName:   "linear-prod",
					SubjectPath:  "data.identifier",
					StaticLabels: map[string]string{"env": "prod"},
				}
			},
		},
		{name: "missing both secret_ref and secret_refs", mutate: func(s *domain.Source) { s.SecretRef = ""; s.SecretRefs = nil }, wantErr: true},
		{name: "duplicate secret_refs", mutate: func(s *domain.Source) {
			s.SecretRefs = []string{"sec_01H2XCEJQTF2NBREXX3VQJHP41", "sec_01H2XCEJQTF2NBREXX3VQJHP41"}
		}, wantErr: true},
		{name: "invalid tenant_id with newline", mutate: func(s *domain.Source) { s.TenantID = "ten\nbad" }, wantErr: true},
		{name: "invalid signature_scheme", mutate: func(s *domain.Source) { s.SignatureScheme = "md5" }, wantErr: true},
		{name: "negative replay_tolerance_sec", mutate: func(s *domain.Source) { s.ReplayToleranceSec = -1 }, wantErr: true},
		{name: "invalid vendor", mutate: func(s *domain.Source) { s.IngestMapping = &domain.SourceIngestMapping{Vendor: "unknown"} }, wantErr: true},
		{name: "reserved source_name namespace", mutate: func(s *domain.Source) { s.IngestMapping = &domain.SourceIngestMapping{SourceName: "job.internal"} }, wantErr: true},
		{name: "reserved static_labels key tenant_id", mutate: func(s *domain.Source) {
			s.IngestMapping = &domain.SourceIngestMapping{StaticLabels: map[string]string{"tenant_id": "evil"}}
		}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := baseValidSource()
			tc.mutate(&src)
			err := src.Validate()
			if tc.wantErr && err == nil {
				t.Fatal("expected validation error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}

func TestSourceEffectiveSecretRefs(t *testing.T) {
	t.Parallel()
	src := baseValidSource()
	src.SecretRefs = []string{"sec_01H2XCEJQTF2NBREXX3VQJHP42", "sec_01H2XCEJQTF2NBREXX3VQJHP41"}
	got := src.EffectiveSecretRefs()
	if len(got) != 2 || got[0] != "sec_01H2XCEJQTF2NBREXX3VQJHP42" {
		t.Fatalf("EffectiveSecretRefs = %v", got)
	}
	legacy := baseValidSource()
	if lg := legacy.EffectiveSecretRefs(); len(lg) != 1 || lg[0] != legacy.SecretRef {
		t.Fatalf("legacy EffectiveSecretRefs = %v", lg)
	}
}
