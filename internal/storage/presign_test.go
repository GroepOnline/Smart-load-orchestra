package storage

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type memEntityStore struct {
	items map[domain.EntityKind]map[string][]byte
}

func newMemEntityStore() *memEntityStore {
	return &memEntityStore{items: map[domain.EntityKind]map[string][]byte{}}
}

func (m *memEntityStore) put(t *testing.T, kind domain.EntityKind, id string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if m.items[kind] == nil {
		m.items[kind] = map[string][]byte{}
	}
	m.items[kind][id] = raw
}

func (m *memEntityStore) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return errors.New("not implemented")
}

func (m *memEntityStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if bucket, ok := m.items[kind]; ok {
		if raw, ok := bucket[id]; ok {
			return raw, 1, nil
		}
	}
	return nil, 0, errors.New("not found")
}

func (m *memEntityStore) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	raw, rev, err := m.Load(ctx, kind, id)
	return raw, rev, "", err
}

func (m *memEntityStore) LoadLifecycle(context.Context, domain.EntityKind, string) (string, error) {
	return "", nil
}

func (m *memEntityStore) Save(context.Context, domain.EntityKind, json.RawMessage, int64) (int64, error) {
	return 0, errors.New("not implemented")
}

func (m *memEntityStore) Remove(context.Context, domain.EntityKind, string, int64) error {
	return errors.New("not implemented")
}

func (m *memEntityStore) Scan(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	var out []json.RawMessage
	for _, raw := range m.items[kind] {
		out = append(out, raw)
	}
	return out, "", nil
}

func newPresignerFixture(t *testing.T, secretBody string, bindings []string) (*EntityPresigner, *memEntityStore, string, string) {
	t.Helper()
	entities := newMemEntityStore()
	secID := "sec_01J00000000000000000000001"
	cshID := "csh_01J00000000000000000000001"
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "s3.json"), []byte(secretBody), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       dir,
		MaxSecretBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resolver.Close() })

	entities.put(t, domain.KindSecretRef, secID, domain.SecretRef{
		Envelope:        domain.Envelope{ID: secID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "s3.json",
		RotationVersion: 1,
		AllowedBindings: bindings,
	})
	entities.put(t, domain.KindCacheStore, cshID, domain.CacheStore{
		Envelope:      domain.Envelope{ID: cshID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:      "https://s3.local.test:9000",
		Bucket:        "artifacts",
		SecretRef:     secID,
		PresignTTLSec: 300,
		PartSizeBytes: MinMultipartPartBytes,
		NamespacePolicy: domain.NamespacePolicy{
			Trusted:   "trusted",
			Untrusted: "untrusted",
		},
	})
	presigner, err := NewEntityPresigner(PresignerConfig{
		Entities:     entities,
		Resolver:     resolver,
		Binding:      "storage",
		Region:       "us-east-1",
		Version:      "1.0.0",
		UsePathStyle: true,
		ScanLimit:    10,
		Clock:        fixedClock{now: now},
	})
	if err != nil {
		t.Fatal(err)
	}
	return presigner, entities, cshID, secID
}

func TestEntityPresignerConfigValidation(t *testing.T) {
	entities := newMemEntityStore()
	resolver, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	base := PresignerConfig{
		Entities:  entities,
		Resolver:  resolver,
		Binding:   "storage",
		Region:    "us-east-1",
		Version:   "1.0.0",
		ScanLimit: 10,
		Clock:     fixedClock{now: time.Now().UTC()},
	}
	cases := []struct {
		name   string
		mutate func(*PresignerConfig)
	}{
		{"nil entities", func(c *PresignerConfig) { c.Entities = nil }},
		{"nil resolver", func(c *PresignerConfig) { c.Resolver = nil }},
		{"empty binding", func(c *PresignerConfig) { c.Binding = "" }},
		{"empty region", func(c *PresignerConfig) { c.Region = "" }},
		{"empty version", func(c *PresignerConfig) { c.Version = "" }},
		{"zero scan limit", func(c *PresignerConfig) { c.ScanLimit = 0 }},
		{"nil clock", func(c *PresignerConfig) { c.Clock = nil }},
	}
	for _, tc := range cases {
		cfg := base
		tc.mutate(&cfg)
		if _, err := NewEntityPresigner(cfg); err == nil {
			t.Errorf("%s: expected error", tc.name)
		}
	}
}

func TestEntityPresignerTrustedAndUntrustedSigV4(t *testing.T) {
	presigner, _, cshID, _ := newPresignerFixture(t, `{"access_key_id":"AKIA123","secret_access_key":"SECRET456","region":"eu-west-1"}`, []string{"storage"})

	for _, tc := range []struct {
		name        string
		cachePolicy string
		scope       Scope
		method      string
		maxTTL      time.Duration
		wantPrefix  string
		wantTTL     time.Duration
	}{
		{
			name:        "trusted PUT via read-write",
			cachePolicy: "read-write",
			scope:       ScopeTrusted,
			method:      PresignMethodPut,
			maxTTL:      45 * time.Second,
			wantPrefix:  "/artifacts/trusted/ten_1/job_1/att_1/build/out.tar.gz",
			wantTTL:     45 * time.Second,
		},
		{
			name:        "untrusted GET via explicit CacheStore ID",
			cachePolicy: cshID,
			scope:       ScopeUntrusted,
			method:      PresignMethodGet,
			maxTTL:      10 * time.Minute,
			wantPrefix:  "/artifacts/untrusted/ten_1/job_1/att_1/logs/summary.json",
			wantTTL:     300 * time.Second,
		},
		{
			name:        "read-only allows GET",
			cachePolicy: "read-only",
			scope:       ScopeTrusted,
			method:      PresignMethodGet,
			maxTTL:      time.Minute,
			wantPrefix:  "/artifacts/trusted/ten_1/job_1/att_1/report.txt",
			wantTTL:     time.Minute,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := presigner.Presign(t.Context(), tc.cachePolicy, PresignRequest{
				Scope:        tc.scope,
				TenantID:     "ten_1",
				JobID:        "job_1",
				AttemptID:    "att_1",
				ArtifactPath: strings.TrimPrefix(tc.wantPrefix, "/artifacts/"+string(tc.scope)+"/ten_1/job_1/att_1/"),
				Method:       tc.method,
				MaxTTL:       tc.maxTTL,
			})
			if err != nil {
				t.Fatalf("Presign: %v", err)
			}
			u, err := url.Parse(res.URL)
			if err != nil {
				t.Fatalf("parse URL: %v", err)
			}
			if u.Path != tc.wantPrefix {
				t.Fatalf("path = %q, want %q", u.Path, tc.wantPrefix)
			}
			q := u.Query()
			if q.Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
				t.Fatalf("missing SigV4 algorithm: %s", res.URL)
			}
			if !strings.Contains(q.Get("X-Amz-Credential"), "/eu-west-1/s3/aws4_request") {
				t.Fatalf("credential scope missing region: %s", q.Get("X-Amz-Credential"))
			}
			if strings.Contains(res.URL, "SECRET456") {
				t.Fatalf("raw secret leaked into presigned URL: %s", res.URL)
			}
			wantExp := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC).Add(tc.wantTTL)
			if !res.ExpiresAt.Equal(wantExp) {
				t.Fatalf("expires_at = %s, want %s", res.ExpiresAt, wantExp)
			}
		})
	}
}

func TestEntityPresignerColonSecretAndErrors(t *testing.T) {
	presigner, _, _, _ := newPresignerFixture(t, "AKIA_COLON:SECRET_COLON\n", []string{"storage"})
	res, err := presigner.Presign(t.Context(), "read-write", PresignRequest{
		Scope:        ScopeTrusted,
		TenantID:     "ten_1",
		JobID:        "job_1",
		AttemptID:    "att_1",
		ArtifactPath: "a.bin",
		Method:       PresignMethodGet,
		MaxTTL:       time.Minute,
	})
	if err != nil {
		t.Fatalf("colon secret presign: %v", err)
	}
	if strings.Contains(res.URL, "SECRET_COLON") {
		t.Fatalf("raw secret leaked into URL")
	}

	// Cache policy denials.
	if _, err := presigner.Presign(t.Context(), "none", PresignRequest{
		Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "a.bin", Method: PresignMethodGet,
	}); !errors.Is(err, ErrPresignForbidden) {
		t.Fatalf("none policy err = %v, want ErrPresignForbidden", err)
	}
	if _, err := presigner.Presign(t.Context(), "read-only", PresignRequest{
		Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "a.bin", Method: PresignMethodPut,
	}); !errors.Is(err, ErrPresignForbidden) {
		t.Fatalf("read-only PUT err = %v, want ErrPresignForbidden", err)
	}

	// Traversal & invalid inputs.
	for _, req := range []PresignRequest{
		{Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "../escape", Method: PresignMethodGet},
		{Scope: Scope("other"), TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "ok", Method: PresignMethodGet},
		{Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job/1", AttemptID: "att_1", ArtifactPath: "ok", Method: PresignMethodGet},
		{Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att/1", ArtifactPath: "ok", Method: PresignMethodGet},
		{Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "", Method: PresignMethodGet},
		{Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "ok", Method: "DELETE"},
	} {
		if _, err := presigner.Presign(t.Context(), "read-write", req); !errors.Is(err, ErrPresignInvalid) {
			t.Fatalf("req %+v err = %v, want ErrPresignInvalid", req, err)
		}
	}

	// Denied secret binding.
	denied, _, _, _ := newPresignerFixture(t, "AKIA:SECRET", []string{"webhook"})
	if _, err := denied.Presign(t.Context(), "read-write", PresignRequest{
		Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "a.bin", Method: PresignMethodGet,
	}); !errors.Is(err, ErrPresignForbidden) {
		t.Fatalf("denied binding err = %v, want ErrPresignForbidden", err)
	}

	// Missing cache store.
	emptyStore := newMemEntityStore()
	resolver, _ := auth.NewResolver(auth.ResolverConfig{})
	emptyPresigner, err := NewEntityPresigner(PresignerConfig{
		Entities: emptyStore, Resolver: resolver, Binding: "storage", Region: "us-east-1", Version: "1.0.0", ScanLimit: 10, Clock: fixedClock{now: time.Now().UTC()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := emptyPresigner.Presign(t.Context(), "read-write", PresignRequest{
		Scope: ScopeTrusted, TenantID: "ten_1", JobID: "job_1", AttemptID: "att_1", ArtifactPath: "a.bin", Method: PresignMethodGet,
	}); !errors.Is(err, ErrCacheStoreNotFound) {
		t.Fatalf("empty cache store err = %v, want ErrCacheStoreNotFound", err)
	}
}
