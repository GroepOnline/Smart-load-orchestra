package verifygate

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckNoLocalGroepOnlineSDKReplaces(t *testing.T) {
	t.Parallel()

	t.Run("accepts tagged upstream GroepOnline SDK requires", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		content := "module example.com/test\n\ngo 1.27.5\n\nrequire (\n\tgithub.com/GroepOnline/chefgroep-auth/packages/auth-go v0.1.0\n\tgithub.com/GroepOnline/chefgroep-status/sdk/go v0.1.0\n)\n"
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := checkNoLocalGroepOnlineSDKReplaces(dir, &out); err != nil {
			t.Fatalf("expected clean go.mod to pass, got %v", err)
		}
	})

	t.Run("rejects local replace targeting GroepOnline auth-go", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		content := "module example.com/test\n\ngo 1.27.5\n\nreplace github.com/GroepOnline/chefgroep-auth/packages/auth-go => ./third_party/auth-go\n"
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err := checkNoLocalGroepOnlineSDKReplaces(dir, &out)
		if err == nil || !strings.Contains(err.Error(), "forbidden local replace") {
			t.Fatalf("expected forbidden local replace error, got %v", err)
		}
	})

	t.Run("rejects local replace targeting GroepOnline status-go", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		content := "module example.com/test\n\ngo 1.27.5\n\nreplace github.com/GroepOnline/chefgroep-status/sdk/go => ./third_party/status-go\n"
		if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		err := checkNoLocalGroepOnlineSDKReplaces(dir, &out)
		if err == nil || !strings.Contains(err.Error(), "forbidden local replace") {
			t.Fatalf("expected forbidden local replace error, got %v", err)
		}
	})
}
