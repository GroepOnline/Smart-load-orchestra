package main

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

func TestReadIngestSecretsFromEnv(t *testing.T) {
	secret1 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-ingest-secret-1"))
	secret2 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-ingest-secret-2"))

	t.Run("unset returns nil", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 0 {
			t.Fatalf("got=%v err=%v, want nil nil", got, err)
		}
	})

	t.Run("comma-separated env secrets", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", secret1+", "+secret2+" ")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 2 {
			t.Fatalf("got=%v err=%v, want 2 secrets", got, err)
		}
	})

	t.Run("secret file", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "ingest.secret")
		if err := os.WriteFile(p, []byte(secret1+"\n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", p)
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 1 || got[0] != secret1 {
			t.Fatalf("got=%v err=%v", got, err)
		}
	})

	t.Run("empty secret file errors", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "empty.secret")
		if err := os.WriteFile(p, []byte("  \n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", p)
		if _, err := readIngestSecretsFromEnv(); err == nil {
			t.Fatal("expected error for empty secret file")
		}
	})
}

func TestExtractWebhookDetailLabels(t *testing.T) {
	if got := controlsvc.ExtractWebhookDetailLabels(nil); got != nil {
		t.Fatalf("nil detail = %v, want nil", got)
	}
	if got := controlsvc.ExtractWebhookDetailLabels(map[string]any{"count": 3}); got != nil {
		t.Fatalf("non-string detail = %v, want nil", got)
	}
	got := controlsvc.ExtractWebhookDetailLabels(map[string]any{
		"env":   "prod",
		"count": 42,
		"labels": map[string]any{
			"tier": "critical",
			"num":  7,
		},
	})
	if len(got) != 2 || got["env"] != "prod" || got["tier"] != "critical" {
		t.Fatalf("ExtractWebhookDetailLabels = %v, want env=prod tier=critical", got)
	}
}
