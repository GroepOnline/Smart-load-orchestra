package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLIHelpDocumentsDPoPKeyEnv(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run([]string{"help"}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("run(help): %v", err)
	}
	if !strings.Contains(stdout.String(), "CHEF_AUTH_DPOP_KEY_FILE") {
		t.Fatalf("chef-cli help missing CHEF_AUTH_DPOP_KEY_FILE:\n%s", stdout.String())
	}
}
