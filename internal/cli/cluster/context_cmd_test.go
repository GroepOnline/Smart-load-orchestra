package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func runCtxCmd(args ...string) (string, string, error) {
	var stdout, stderr bytes.Buffer
	err := Command()(context.Background(), args, strings.NewReader(""), &stdout, &stderr)
	return stdout.String(), stderr.String(), err
}

func TestContextCommandLifecycle(t *testing.T) {
	isolateClusterEnv(t)

	// Empty list and missing current.
	out, _, err := runCtxCmd("list")
	if err != nil || !strings.Contains(out, "No contexts configured") {
		t.Fatalf("list empty = %q, %v", out, err)
	}
	if _, _, err := runCtxCmd("current"); err == nil {
		t.Fatal("expected error for current when no context configured")
	}

	// Set two contexts.
	out, _, err = runCtxCmd("set", "staging", "--endpoint", "https://staging.internal", "--telemetry-endpoint", "https://tel.staging.internal", "--issuer", "https://auth.staging.internal", "--json")
	if err != nil {
		t.Fatalf("set staging failed: %v", err)
	}
	var setResp map[string]any
	if err := json.Unmarshal([]byte(out), &setResp); err != nil || setResp["current"] != true {
		t.Fatalf("unexpected set response: %s (%v)", out, err)
	}

	if _, _, err := runCtxCmd("set", "prod", "--endpoint", "https://prod.internal"); err != nil {
		t.Fatalf("set prod failed: %v", err)
	}

	// Current should still be staging (first created).
	out, _, err = runCtxCmd("current")
	if err != nil || strings.TrimSpace(out) != "staging" {
		t.Fatalf("current = %q, %v; want staging", out, err)
	}

	// Switch to prod.
	out, _, err = runCtxCmd("use", "prod", "--json")
	if err != nil {
		t.Fatalf("use prod failed: %v", err)
	}
	if !strings.Contains(out, `"current_context": "prod"`) {
		t.Fatalf("unexpected use output: %s", out)
	}

	// List JSON shows prod as current.
	out, _, err = runCtxCmd("list", "--json")
	if err != nil {
		t.Fatalf("list --json failed: %v", err)
	}
	var listResp struct {
		CurrentContext string            `json:"current_context"`
		Contexts       []contextListItem `json:"contexts"`
	}
	if err := json.Unmarshal([]byte(out), &listResp); err != nil {
		t.Fatalf("list json invalid: %v", err)
	}
	if listResp.CurrentContext != "prod" || len(listResp.Contexts) != 2 {
		t.Fatalf("unexpected list response: %+v", listResp)
	}

	// Missing profile fails on use and delete.
	if _, _, err := runCtxCmd("use", "missing"); err == nil {
		t.Fatal("expected error for use missing")
	}
	if _, _, err := runCtxCmd("delete", "missing"); err == nil {
		t.Fatal("expected error for delete missing")
	}

	// Delete active context clears current_context.
	out, _, err = runCtxCmd("delete", "prod", "--json")
	if err != nil {
		t.Fatalf("delete prod failed: %v", err)
	}
	if !strings.Contains(out, `"cleared_current": true`) {
		t.Fatalf("unexpected delete output: %s", out)
	}
	if _, _, err := runCtxCmd("current"); err == nil {
		t.Fatal("expected error after deleting current context")
	}

	// Help and invalid subcommand.
	if out, _, err := runCtxCmd("--help"); err != nil || !strings.Contains(out, "chef-cli context") {
		t.Fatalf("context --help = %q, %v", out, err)
	}
	if _, _, err := runCtxCmd(); err == nil {
		t.Fatal("expected error for empty context args")
	}
	if _, _, err := runCtxCmd("bogus"); err == nil {
		t.Fatal("expected error for bogus subcommand")
	}

	// Text list, current --json, set update preserving fields, and argument validation.
	if _, _, err := runCtxCmd("use", "staging"); err != nil {
		t.Fatalf("use staging text failed: %v", err)
	}
	if out, _, err := runCtxCmd("list"); err != nil || !strings.Contains(out, "* staging") || !strings.Contains(out, "telemetry=") {
		t.Fatalf("list text = %q, %v", out, err)
	}
	if out, _, err := runCtxCmd("current", "--json"); err != nil || !strings.Contains(out, `"name": "staging"`) {
		t.Fatalf("current --json = %q, %v", out, err)
	}
	if _, _, err := runCtxCmd("set", "staging", "--resource", "https://res.staging.internal", "--client-id", "my-cli"); err != nil {
		t.Fatalf("set update failed: %v", err)
	}
	if _, _, err := runCtxCmd("set", "new-no-ep"); err == nil {
		t.Fatal("expected error for context set without --endpoint on new context")
	}
	if _, _, err := runCtxCmd("list", "extra"); err == nil {
		t.Fatal("expected error for context list with extra arg")
	}
	if _, _, err := runCtxCmd("current", "extra"); err == nil {
		t.Fatal("expected error for context current with extra arg")
	}
	if _, _, err := runCtxCmd("use"); err == nil {
		t.Fatal("expected error for context use without name")
	}
	if _, _, err := runCtxCmd("delete"); err == nil {
		t.Fatal("expected error for context delete without name")
	}
	if out, _, err := runCtxCmd("delete", "staging"); err != nil || !strings.Contains(out, `Deleted context "staging"`) {
		t.Fatalf("delete text = %q, %v", out, err)
	}
}
