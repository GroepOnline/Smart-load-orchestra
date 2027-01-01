// Command chef-runner is the headless workload runner entrypoint supporting
// one-shot execution (--run-attempt, --run-next) and continuous background
// worker operation (--daemon).
package main

import (
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runnerapp"
)

// version is stamped at build time via -ldflags "-X main.version=...".
var (
	version  = "dev"
	exitFunc = os.Exit
)

func main() {
	exitFunc(runnerapp.Main(version, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
