package main

import (
	"os"
	"testing"
)

func TestMainForwardsVersionAndExitCode(t *testing.T) {
	origArgs, origExit, origVersion := os.Args, exitFunc, version
	t.Cleanup(func() {
		os.Args, exitFunc, version = origArgs, origExit, origVersion
	})
	version = "v9.9.9"

	gotCode := 0
	exitFunc = func(code int) { gotCode = code }
	os.Args = []string{"chef-server", "--planes=node,telemetry"}
	main()
	if gotCode != 0 {
		t.Fatalf("valid main() exit code = %d; want 0", gotCode)
	}

	os.Args = []string{"chef-server", "--planes=unknown"}
	main()
	if gotCode != 1 {
		t.Fatalf("invalid main() exit code = %d; want 1", gotCode)
	}
}
