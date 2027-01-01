// Command chef-cli is the headless, API-first control client for the
// Smart Workload Orchestrator (SPEC v2.4 A6.2).
package main

import (
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp"
)

// version is the binary version reported to the control plane. Release
// builds override it with -ldflags "-X main.version=<semver>".
var (
	version  = "dev"
	exitFunc = os.Exit
)

func main() {
	exitFunc(cliapp.Main(version, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
