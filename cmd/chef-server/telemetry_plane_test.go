package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadIngestSecretsFromEnv(t *testing.T) {
	t.Run("unset returns nil", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 0 {
			t.Fatalf("got=%v err=%v, want nil nil", got, err)
		}
	})

	t.Run("comma-separated env secrets", func(t *testing.T) {
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw, whsec_c2VjcmV0Mg== ")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", "")
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 2 {
			t.Fatalf("got=%v err=%v, want 2 secrets", got, err)
		}
	})

	t.Run("secret file", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "ingest.secret")
		if err := os.WriteFile(p, []byte("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw\n"), 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		t.Setenv("CHEF_SPOOR_INGEST_SECRET", "")
		t.Setenv("CHEF_SPOOR_INGEST_SECRET_FILE", p)
		got, err := readIngestSecretsFromEnv()
		if err != nil || len(got) != 1 || got[0] != "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw" {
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
