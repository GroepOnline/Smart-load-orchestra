package controlcmd

import (
	"context"
	"fmt"
	"io"
	"net/http"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type webhookOps struct{}

func (webhookOps) Get(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error) {
	return client.GetWebhookDestination(ctx, id)
}

func (webhookOps) Create(ctx context.Context, client *controlsdk.Client, key string, dryRun bool, body io.Reader) (*http.Response, error) {
	return client.CreateWebhookDestinationWithBody(ctx, &controlsdk.CreateWebhookDestinationParams{IdempotencyKey: key, DryRun: dryRunPtr(dryRun)}, "application/json", body)
}

func (webhookOps) Update(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error) {
	return client.PutWebhookDestinationWithBody(ctx, id, &controlsdk.PutWebhookDestinationParams{IfMatch: ifMatch, DryRun: dryRunPtr(dryRun)}, "application/json", body)
}

func (webhookOps) Delete(ctx context.Context, client *controlsdk.Client, id, ifMatch string) (*http.Response, error) {
	return client.DeleteWebhookDestination(ctx, id, &controlsdk.DeleteWebhookDestinationParams{IfMatch: ifMatch})
}

var webhookCRUD = resourceCRUD{
	name:     "webhook",
	docLabel: "WebhookDestination",
	basePath: "/v1/control/webhooks/out",
	ops:      webhookOps{},
}

func isWebhookSubcommand(arg string) bool {
	switch arg {
	case "create", "update", "delete":
		return true
	default:
		return false
	}
}

func webhookFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--file", "-f", "--idempotency-key", "--if-match":
		return true
	default:
		return false
	}
}

// WebhookCommand returns the `chef-cli webhook` write command handler.
func (r *Runner) WebhookCommand() func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return r.webhookCmd
}

func (r *Runner) webhookCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, remaining, ok := extractCommandAction(args, webhookFlagTakesValue, isWebhookSubcommand); ok {
		switch action {
		case "create":
			return r.runCreate(ctx, webhookCRUD, remaining, stdin, stdout, stderr)
		case "update":
			return r.runUpdate(ctx, webhookCRUD, remaining, stdin, stdout, stderr)
		case "delete":
			return r.runDelete(ctx, webhookCRUD, remaining, stdout, stderr)
		}
	}
	action, _, ok := extractCommandAction(args, webhookFlagTakesValue, nil)
	if !ok {
		return fmt.Errorf("webhook requires a subcommand (create, update, delete)")
	}
	return fmt.Errorf("unknown webhook subcommand %q (supported: create, update, delete)", action)
}
