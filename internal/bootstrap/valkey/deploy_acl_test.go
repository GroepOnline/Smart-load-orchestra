package valkey_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func TestOrchestraDevDeployScriptGeneratesCompleteValkeyACL(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not installed")
	}

	deployPath := filepath.Join("..", "..", "..", "deploy", "orchestra-dev", "deploy.sh")
	aclPath := filepath.Join("..", "..", "..", "configs", "valkey-acl.json")

	scriptBytes, err := os.ReadFile(deployPath)
	if err != nil {
		t.Fatalf("read deploy.sh: %v", err)
	}
	script := string(scriptBytes)

	if !strings.Contains(script, "chmod 0644 \\$dir.new/users.acl") {
		t.Fatalf("deploy.sh must chmod 0644 $dir.new/users.acl after sed -i under umask 077 so container UID 999 can read it")
	}

	re := regexp.MustCompile("(?s)jq -r '\\n(.*?)\\n' \"\\$bundle/configs/valkey-acl\\.json\"")
	match := re.FindStringSubmatch(script)
	if len(match) != 2 {
		t.Fatalf("failed to extract users.acl jq filter from %s", deployPath)
	}

	cmd := exec.Command("jq", "-r", match[1], aclPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("jq failed: %v\noutput:\n%s", err, string(out))
	}

	var serverLine string
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if strings.HasPrefix(line, "user orchestra_server ") {
			serverLine = line
			break
		}
	}
	if serverLine == "" {
		t.Fatalf("missing user orchestra_server line in generated users.acl:\n%s", string(out))
	}

	for _, want := range []string{
		"%RW~{dpop:control:*}:*",
		"%RW~{dpop:node:*}:*",
		"%RW~{dpop:telemetry:*}:*",
		"%RW~{tenant:exl}:lease:worker:node:*",
		"&{tenant:ctl-ilb-policy}:*",
		"&{tenant:ctl-pool}:ch:backlog:wake",
		"&{pool:*}:ch:*",
		"&{tenant:ctl-event}:ch:*",
	} {
		if !strings.Contains(serverLine, want) {
			t.Errorf("generated orchestra_server ACL line missing %q\nline: %s", want, serverLine)
		}
	}
}
