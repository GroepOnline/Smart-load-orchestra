package cliapp

import (
	"context"
	"errors"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/metagate"
)

const (
	envMetaGateBin            = "CHEF_META_GATE_BIN"
	envMetaGateMinVersion     = "CHEF_META_GATE_MIN_VERSION"
	defaultMinMetaGateVersion = "v0.7.10"
)

// metaCmd forwards to the shared ChefGroep meta-harness (meta-gate / harness).
// The implementation lives in GroepOnline/chefgroep-meta-harness; chef-cli only
// provides the unified entry point so operators do not need a second PATH lookup.
func metaCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if err := metagate.Run(ctx, args, envMetaGateBin, envMetaGateMinVersion, defaultMinMetaGateVersion, stdin, stdout, stderr); err != nil {
		if exit, ok := errors.AsType[*metagate.ExitError](err); ok {
			return &exitCodeError{code: exit.Code, msg: exit.Msg, silent: exit.Silent}
		}
		return err
	}
	return nil
}
