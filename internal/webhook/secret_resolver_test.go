package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubEntityStore struct {
	domain.EntityStore
	items map[string]json.RawMessage
}

func (s *stubEntityStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	raw, ok := s.items[string(kind)+":"+id]
	if !ok {
		return nil, 0, errors.New("not found")
	}
	return raw, 1, nil
}

func (s *stubEntityStore) Create(context.Context, domain.EntityKind, json.RawMessage) error {
	return nil
}

func (s *stubEntityStore) Save(context.Context, domain.EntityKind, json.RawMessage, int64) (int64, error) {
	return 0, nil
}

func (s *stubEntityStore) Remove(context.Context, domain.EntityKind, string, int64) error {
	return nil
}

func (s *stubEntityStore) Scan(context.Context, domain.EntityKind, string, int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

func putSecretRef(t *testing.T, store *stubEntityStore, id string, provider domain.SecretProvider, uri string, bindings []string) {
	t.Helper()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	sr := domain.SecretRef{
		Envelope: domain.Envelope{
			ID:            id,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Provider:        provider,
		ExternalURI:     uri,
		RotationVersion: 1,
		AllowedBindings: bindings,
	}
	raw, err := json.Marshal(sr)
	if err != nil {
		t.Fatal(err)
	}
	store.items[string(domain.KindSecretRef)+":"+id] = raw
}

func TestNewEntitySecretResolverValidation(t *testing.T) {
	store := &stubEntityStore{items: make(map[string]json.RawMessage)}
	res, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Close() }()

	if _, err := NewEntitySecretResolver(nil, res, "webhook"); err == nil {
		t.Fatal("expected error for nil entity store")
	}
	if _, err := NewEntitySecretResolver(store, nil, "webhook"); err == nil {
		t.Fatal("expected error for nil auth resolver")
	}
	if _, err := NewEntitySecretResolver(store, res, ""); err == nil {
		t.Fatal("expected error for empty binding")
	}
	if _, err := NewEntitySecretResolver(store, res, "  "); err == nil {
		t.Fatal("expected error for blank binding")
	}
}

func TestEntitySecretResolverBackendsAndFailClosedBindings(t *testing.T) {
	dir := t.TempDir()
	fileSecret := testWebhookSecret("ZmlsZV9zZWNyZXRfbWF0ZXJpYWxfMzJfYnl0ZXM=")
	if err := os.WriteFile(filepath.Join(dir, "hook.key"), []byte(fileSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	envSecret := testWebhookSecret("ZW52X3NlY3JldF9tYXRlcmlhbF8zMl9ieXRlc18x")
	t.Setenv("TEST_WEBHOOK_SIGNING_SECRET", envSecret)

	vaultSecret := testWebhookSecret("dmF1bHRfc2VjcmV0X21hdGVyaWFsXzMyX2J5dGVz")
	kmsSecret := testWebhookSecret("a21zX3NlY3JldF9tYXRlcmlhbF8zMl9ieXRlc18x")

	authRes, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       dir,
		MaxSecretBytes: 4096,
		Custom: []auth.Backend{
			auth.BackendFunc{
				Name: "vault",
				Fn: func(_ context.Context, uri string) ([]byte, error) {
					if uri == "secret/data/webhook" {
						return []byte(vaultSecret), nil
					}
					return nil, auth.ErrSecretNotFound
				},
			},
			auth.BackendFunc{
				Name: "kms_envelope",
				Fn: func(_ context.Context, uri string) ([]byte, error) {
					if uri == "kms://key/webhook" {
						return []byte(kmsSecret), nil
					}
					return nil, auth.ErrSecretNotFound
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = authRes.Close() }()

	store := &stubEntityStore{items: make(map[string]json.RawMessage)}
	const (
		secEnv    = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA1"
		secFile   = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA2"
		secVault  = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA3"
		secKMS    = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA4"
		secDenied = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA5"
		secEmpty  = "sec_01ARZ3NDEKTSV4RRFFQ69G5FA6"
	)
	putSecretRef(t, store, secEnv, domain.SecretEnv, "TEST_WEBHOOK_SIGNING_SECRET", []string{"webhook"})
	putSecretRef(t, store, secFile, domain.SecretFile, "hook.key", []string{"webhook"})
	putSecretRef(t, store, secVault, domain.SecretVault, "secret/data/webhook", []string{"webhook"})
	putSecretRef(t, store, secKMS, domain.SecretKMSEnvelope, "kms://key/webhook", []string{"webhook"})
	putSecretRef(t, store, secDenied, domain.SecretEnv, "TEST_WEBHOOK_SIGNING_SECRET", []string{"other-binding"})
	putSecretRef(t, store, secEmpty, domain.SecretFile, "empty.key", []string{"webhook"})

	resolve, err := NewEntitySecretResolver(store, authRes, "webhook")
	if err != nil {
		t.Fatal(err)
	}

	got, err := resolve(context.Background(), []string{secEnv, secFile, secVault, secKMS})
	if err != nil {
		t.Fatalf("resolve valid refs: %v", err)
	}
	want := []string{envSecret, fileSecret, vaultSecret, kmsSecret}
	if len(got) != len(want) {
		t.Fatalf("len=%d want=%d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("secret[%d] mismatch", i)
		}
	}

	if _, err := resolve(context.Background(), nil); !errors.Is(err, ErrNoSecretRefs) {
		t.Fatalf("empty refs err=%v, want ErrNoSecretRefs", err)
	}
	if _, err := resolve(context.Background(), []string{"bad-id"}); err == nil {
		t.Fatal("expected error for invalid secret ref id")
	}
	if _, err := resolve(context.Background(), []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FA9"}); err == nil {
		t.Fatal("expected error for missing secret ref")
	}
	_, err = resolve(context.Background(), []string{secDenied})
	if !errors.Is(err, auth.ErrSecretBindingDenied) {
		t.Fatalf("denied ref err=%v, want ErrSecretBindingDenied", err)
	}
	if strings.Contains(err.Error(), envSecret) {
		t.Fatal("error leaked secret material")
	}
	if _, err := resolve(context.Background(), []string{secEmpty}); err == nil {
		t.Fatal("empty secret material accepted")
	}
}

func testWebhookSecret(encodedPayload string) string {
	return strings.Join([]string{"whsec", encodedPayload}, "_")
}
