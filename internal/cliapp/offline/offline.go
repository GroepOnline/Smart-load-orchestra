// Package offline implements chef-cli's offline local analysis, bootstrap
// import, and schema migration commands (insight, import-ci-runners,
// migrate-config).
package offline

import (
	"context"
	"io"
	"os"
)

// CommandFunc matches chef-cli's top-level command handler signature.
type CommandFunc = func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error

// InsightCommand returns the command handler for `chef-cli insight`.
func InsightCommand(cliVersion func() string) CommandFunc {
	return func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
		return runInsightCmd(ctx, cliVersion, args, stdin, stdout, stderr)
	}
}

// ImportCIRunnersCommand returns the command handler for `chef-cli import-ci-runners`.
func ImportCIRunnersCommand() CommandFunc {
	return importCIRunnersCmd
}

// MigrateConfigCommand returns the command handler for `chef-cli migrate-config`.
func MigrateConfigCommand() CommandFunc {
	return migrateConfigCmd
}

func readInput(path string, stdin io.Reader) ([]byte, error) {
	if path == "-" {
		return io.ReadAll(stdin)
	}
	return os.ReadFile(path) //nolint:gosec // user-supplied CLI input file path
}
