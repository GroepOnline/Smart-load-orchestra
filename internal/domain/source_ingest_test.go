package domain

import (
	"strings"
	"testing"
	"time"
)

func validTestSource() Source {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	return Source{
		ID:              "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SchemaVersion:   SchemaV1,
		Revision:        1,
		CreatedAt:       now,
		UpdatedAt:       now,
		TrustTier:       "trusted",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		CronPriorityCap: 5,
		LabelMapping:    map[string]string{"urgent": "p1"},
	}
}

func TestSourceValidate_BackwardCompatAndDynamicFields(t *testing.T) {
	t.Parallel()
	legacy := validTestSource()
	if err := legacy.Validate(); err != nil {
		t.Fatalf("legacy Source.Validate() failed: %v", err)
	}
	if refs := legacy.EffectiveSecretRefs(); len(refs) != 1 || refs[0] != legacy.SecretRef {
		t.Fatalf("EffectiveSecretRefs() = %v; want [%s]", refs, legacy.SecretRef)
	}

	dynamic := validTestSource()
	dynamic.TenantID = "tenant-acme"
	dynamic.SecretRefs = []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", "sec_01ARZ3NDEKTSV4RRFFQ69G5FAW"}
	dynamic.SignatureScheme = WebhookSignatureLinear
	dynamic.ReplayToleranceSec = 300
	dynamic.IngestMapping = &SourceIngestMapping{
		Provider:        SourceIngestProviderLinear,
		DefaultSource:   "linear",
		EventTypePath:   "type",
		EventTypeHeader: "Linear-Event",
		EventTypeMap:    map[string]string{"Issue.create": "issue.created"},
		SubjectPath:     "data.identifier",
		LabelPath:       "data.priorityLabel",
		MessagePath:     "data.title",
		TimestampPath:   "createdAt",
		DetailFields:    map[string]string{"team_key": "data.team.key"},
	}
	if err := dynamic.Validate(); err != nil {
		t.Fatalf("dynamic Source.Validate() failed: %v", err)
	}
	refs := dynamic.EffectiveSecretRefs()
	if len(refs) != 2 || refs[0] != dynamic.SecretRefs[0] || refs[1] != dynamic.SecretRefs[1] {
		t.Fatalf("EffectiveSecretRefs() = %v; want %v", refs, dynamic.SecretRefs)
	}
	refs[0] = "mutated"
	if dynamic.SecretRefs[0] == "mutated" {
		t.Fatal("EffectiveSecretRefs returned aliased slice")
	}

	empty := Source{}
	if got := empty.EffectiveSecretRefs(); got != nil {
		t.Fatalf("empty.EffectiveSecretRefs() = %v; want nil", got)
	}
}

func TestSourceValidate_DynamicWebhookRejections(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(*Source)
		want   string
	}{
		{
			name: "too many secret_refs",
			mutate: func(s *Source) {
				s.SecretRefs = make([]string, 9)
				for i := range s.SecretRefs {
					s.SecretRefs[i] = "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"
				}
			},
			want: "secret_refs",
		},
		{
			name:   "invalid secret_ref id",
			mutate: func(s *Source) { s.SecretRefs = []string{"bad_id"} },
			want:   "secret_refs[0]",
		},
		{
			name: "duplicate secret_refs",
			mutate: func(s *Source) {
				s.SecretRefs = []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV", "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"}
			},
			want: "secret_refs[1]",
		},
		{
			name:   "tenant_id with whitespace",
			mutate: func(s *Source) { s.TenantID = "tenant acme" },
			want:   "tenant_id",
		},
		{
			name:   "unsupported signature_scheme",
			mutate: func(s *Source) { s.SignatureScheme = "md5" },
			want:   "signature_scheme",
		},
		{
			name:   "negative replay_tolerance_sec",
			mutate: func(s *Source) { s.ReplayToleranceSec = -1 },
			want:   "replay_tolerance_sec",
		},
		{
			name:   "excessive replay_tolerance_sec",
			mutate: func(s *Source) { s.ReplayToleranceSec = 86401 },
			want:   "replay_tolerance_sec",
		},
		{
			name:   "unsupported ingest_mapping.provider",
			mutate: func(s *Source) { s.IngestMapping = &SourceIngestMapping{Provider: "jira"} },
			want:   "ingest_mapping.provider",
		},
		{
			name:   "reserved default_source",
			mutate: func(s *Source) { s.IngestMapping = &SourceIngestMapping{DefaultSource: "job"} },
			want:   "ingest_mapping.default_source",
		},
		{
			name:   "invalid dot path",
			mutate: func(s *Source) { s.IngestMapping = &SourceIngestMapping{SubjectPath: "data..id"} },
			want:   "ingest_mapping.subject_path",
		},
		{
			name:   "invalid event_type_header",
			mutate: func(s *Source) { s.IngestMapping = &SourceIngestMapping{EventTypeHeader: " X-Event "} },
			want:   "ingest_mapping.event_type_header",
		},
		{
			name: "reserved event_type_map value",
			mutate: func(s *Source) {
				s.IngestMapping = &SourceIngestMapping{EventTypeMap: map[string]string{"a": "internal.hack"}}
			},
			want: "ingest_mapping.event_type_map.a",
		},
		{
			name: "forbidden detail_fields key tenant_id",
			mutate: func(s *Source) {
				s.IngestMapping = &SourceIngestMapping{DetailFields: map[string]string{"tenant_id": "org.id"}}
			},
			want: "ingest_mapping.detail_fields.tenant_id",
		},
		{
			name: "forbidden detail_fields key _chef_webhook_trigger",
			mutate: func(s *Source) {
				s.IngestMapping = &SourceIngestMapping{DetailFields: map[string]string{"_chef_webhook_trigger": "x"}}
			},
			want: "ingest_mapping.detail_fields._chef_webhook_trigger",
		},
		{
			name: "invalid detail_fields path",
			mutate: func(s *Source) {
				s.IngestMapping = &SourceIngestMapping{DetailFields: map[string]string{"repo": ".bad"}}
			},
			want: "ingest_mapping.detail_fields.repo",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			src := validTestSource()
			tc.mutate(&src)
			err := src.Validate()
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q; want substring %q", err.Error(), tc.want)
			}
		})
	}
}
