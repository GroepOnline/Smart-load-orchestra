package main

import (
	"context"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/controlcmd"
)

var controlRunner = controlcmd.NewRunner(resolveEndpoint, apiDo, controlcmd.WithRedactor(redactCredential))

func webhookCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return controlRunner.WebhookCommand()(ctx, args, stdin, stdout, stderr)
}
