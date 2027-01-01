package main

import (
	"os"
	"testing"
)

func TestMainForwardsVersion(t *testing.T) {
	origArgs, origExit, origVersion := os.Args, exitFunc, version
	t.Cleanup(func() {
		os.Args, exitFunc, version = origArgs, origExit, origVersion
	})
	gotCode := -1
	exitFunc = func(code int) { gotCode = code }
	version = "v9.9.9"
	os.Args = []string{"chef-runner", "--version"}
	main()
	if gotCode != 0 {
		t.Fatalf("main() exit code = %d; want 0", gotCode)
	}
}
