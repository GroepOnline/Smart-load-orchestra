package main

import (
	"context"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/controlcmd"
	clitrigger "github.com/GroepOnline/Smart-load-orchestra/internal/cli/eventtrigger"
)

var controlRunner = controlcmd.NewRunner(resolveEndpoint, apiDo, controlcmd.WithRedactor(redactCredential))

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

func isWebhookSubcommand(arg string) bool {
	switch arg {
	case "list", "get", "create", "update", "delete", "preview", "test":
		return true
	default:
		return false
	}
}

func webhookCommandFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--idempotency-key", "--cursor", "--file", "-f", "--event-id", "--event-type", "--if-match":
		return true
	default:
		return false
	}
}

func webhookCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, _, ok := extractCommandAction(args, webhookCommandFlagTakesValue, isWebhookSubcommand); ok {
		switch action {
		case "create", "update", "delete":
			return controlRunner.WebhookCommand()(ctx, args, stdin, stdout, stderr)
		}
	}
	return clitrigger.WebhookCommand(controlTriggerDeps())(ctx, args, stdin, stdout, stderr)
}
