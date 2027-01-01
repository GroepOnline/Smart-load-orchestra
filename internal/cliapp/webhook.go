package cliapp

import (
	"context"
	"io"

	clitrigger "github.com/GroepOnline/Smart-load-orchestra/internal/cli/eventtrigger"
)

func controlTriggerDeps() clitrigger.Deps {
	return clitrigger.Deps{
		ResolveEndpoint:           resolveEndpoint,
		APIDo:                     apiDo,
		ReadBody:                  readBody,
		WriteBody:                 writeBody,
		ResponseError:             responseError,
		GetPath:                   getPath,
		GetJSON:                   getJSON,
		ResourceID:                resourceID,
		NormalizeIfMatch:          normalizeIfMatch,
		ReadPayload:               readSchedulePayload,
		ResolveIdempotencyKey:     resolveIdempotencyKey,
		WithGeneratedKeyHint:      withGeneratedKeyHint,
		WithCommittedWriteKeyHint: withCommittedWriteKeyHint,
		ExtractCommandAction:      extractCommandAction,
		HasCommandHelpArg:         hasCommandHelpArg,
		IDGetCmd: func(name, pathTemplate string) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
			return idGetCmd(name, pathTemplate)
		},
	}
}

func eventTriggerCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return clitrigger.Command(controlTriggerDeps())(ctx, args, stdin, stdout, stderr)
}

func webhookCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return clitrigger.WebhookCommand(controlTriggerDeps())(ctx, args, stdin, stdout, stderr)
}
