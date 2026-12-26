package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCloudChromeAndVerifyGateSubcommands(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if rc := run([]string{"cloud-chrome", "--help"}, strings.NewReader(""), &stdout, &stderr); rc != 0 {
		t.Fatalf("cloud-chrome --help rc=%d stderr=%s", rc, stderr.String())
	}
	if !strings.Contains(stdout.String(), "cloud-agent-chrome.sh") {
		t.Fatalf("unexpected cloud-chrome help: %s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if rc := run([]string{"verify-gate"}, strings.NewReader(""), &stdout, &stderr); rc == 0 {
		t.Fatal("expected verify-gate with no args to fail closed")
	}
	if !strings.Contains(stderr.String(), "BLOCKED:") {
		t.Fatalf("unexpected verify-gate stderr: %s", stderr.String())
	}
}
