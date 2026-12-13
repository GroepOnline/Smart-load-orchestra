package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeSecretRefLoader struct {
	items map[string]json.RawMessage
}

func (f *fakeSecretRefLoader) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if kind != domain.KindSecretRef {
		return nil, 0, errors.New("unexpected kind")
	}
	raw, ok := f.items[id]
	if !ok {
		return nil, 0, errors.New("not found")
	}
	return raw, 1, nil
}

func mustMarshalSecretRef(t *testing.T, id string, provider domain.SecretProvider, uri string, bindings []string) json.RawMessage {
	t.Helper()
	now := time.UnixMilli(1700000000000).UTC()
	raw, err := json.Marshal(domain.SecretRef{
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
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestNewEntitySecretResolverValidation(t *testing.T) {
	loader := &fakeSecretRefLoader{items: map[string]json.RawMessage{}}
	authRes, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authRes.Close() })

	if _, err := NewEntitySecretResolver(nil, authRes, "webhook:sign"); err == nil {
		t.Fatal("nil loader accepted")
	}
	if _, err := NewEntitySecretResolver(loader, nil, "webhook:sign"); err == nil {
		t.Fatal("nil auth resolver accepted")
	}
	if _, err := NewEntitySecretResolver(loader, authRes, "  "); err == nil {
		t.Fatal("blank binding accepted")
	}
}

func TestEntitySecretResolverEnvAndFileBackends(t *testing.T) {
	secretDir := t.TempDir()
	envKey := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	fileKey := "whsec_" + base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))
	t.Setenv("TEST_WEBHOOK_SIGN_KEY", envKey)
	if err := os.WriteFile(filepath.Join(secretDir, "signing.key"), []byte(fileKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "empty.key"), []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	loader := &fakeSecretRefLoader{items: map[string]json.RawMessage{
		"sec_env":       mustMarshalSecretRef(t, "sec_env", domain.SecretEnv, "TEST_WEBHOOK_SIGN_KEY", []string{"webhook:sign"}),
		"sec_file":      mustMarshalSecretRef(t, "sec_file", domain.SecretFile, "signing.key", []string{"webhook:sign", "other"}),
		"sec_denied":    mustMarshalSecretRef(t, "sec_denied", domain.SecretEnv, "TEST_WEBHOOK_SIGN_KEY", []string{"source:ingress"}),
		"sec_empty":     mustMarshalSecretRef(t, "sec_empty", domain.SecretFile, "empty.key", []string{"webhook:sign"}),
		"sec_malformed": json.RawMessage(`{not-json`),
	}}

	authRes, err := auth.NewResolver(auth.ResolverConfig{FileRoot: secretDir, MaxSecretBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authRes.Close() })

	resolve, err := NewEntitySecretResolver(loader, authRes, "webhook:sign")
	if err != nil {
		t.Fatal(err)
	}

	// Empty refs returns nil, nil so NewSigner rejects cleanly.
	if got, err := resolve(t.Context(), nil); err != nil || got != nil {
		t.Fatalf("empty refs = %v, %v", got, err)
	}

	// Dual signing across env + file backends.
	got, err := resolve(t.Context(), []string{"sec_env", "sec_file"})
	if err != nil {
		t.Fatalf("resolve env+file: %v", err)
	}
	if len(got) != 2 || got[0] != envKey || got[1] != fileKey {
		t.Fatalf("resolved secrets mismatch: got len=%d", len(got))
	}

	// Missing binding fails closed without leaking secret material.
	if _, err := resolve(t.Context(), []string{"sec_denied"}); !errors.Is(err, auth.ErrSecretBindingDenied) {
		t.Fatalf("denied binding err = %v; want ErrSecretBindingDenied", err)
	} else if strings.Contains(err.Error(), envKey) {
		t.Fatalf("error leaked secret material: %v", err)
	}

	// Missing entity, malformed JSON, and empty material fail closed.
	if _, err := resolve(t.Context(), []string{"sec_missing"}); err == nil {
		t.Fatal("missing ref accepted")
	}
	if _, err := resolve(t.Context(), []string{"sec_malformed"}); err == nil {
		t.Fatal("malformed ref accepted")
	}
	if _, err := resolve(t.Context(), []string{"sec_empty"}); err == nil {
		t.Fatal("empty secret material accepted")
	}
}

func TestDispatcherFailsClosedOnDeniedSecretBinding(t *testing.T) {
	t.Setenv("TEST_DENIED_WEBHOOK_KEY", testSecret)
	loader := &fakeSecretRefLoader{items: map[string]json.RawMessage{
		"sec_denied": mustMarshalSecretRef(t, "sec_denied", domain.SecretEnv, "TEST_DENIED_WEBHOOK_KEY", []string{"source:only"}),
	}}
	authRes, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authRes.Close() })
	resolve, err := NewEntitySecretResolver(loader, authRes, "webhook:sign")
	if err != nil {
		t.Fatal(err)
	}

	var hits int
	d, server, dlq := newTestDispatcher(t, func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.WriteHeader(http.StatusOK)
	})
	d.resolve = resolve

	res := d.Deliver(t.Context(), Delivery{
		ID:         DeliveryID("sub_1", "evt_1"),
		Endpoint:   server.URL + "/hook",
		EventType:  "job.queued",
		Payload:    []byte(`{"id":"evt_1"}`),
		SecretRefs: []string{"sec_denied"},
	})
	if res.OK || res.Retryable || res.DeadLettered || !errors.Is(res.Err, auth.ErrSecretBindingDenied) {
		t.Fatalf("unexpected result for denied binding: %+v", res)
	}
	if hits != 0 {
		t.Fatalf("receiver got %d requests for denied binding; want 0", hits)
	}
	items, err := dlq.List(t.Context())
	if err != nil || len(items) != 0 {
		t.Fatalf("denied binding should not dead-letter: items=%v err=%v", items, err)
	}
}
