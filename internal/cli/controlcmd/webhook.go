package controlcmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/spf13/pflag"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type webhookOps struct{}

func (webhookOps) List(ctx context.Context, client *controlsdk.Client, cursor *string) (*http.Response, error) {
	return client.ListWebhookDestination(ctx, &controlsdk.ListWebhookDestinationParams{Cursor: cursor})
}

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
	case "list", "get", "create", "update", "delete", "test":
		return true
	default:
		return false
	}
}

func webhookFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--file", "-f", "--idempotency-key", "--if-match":
		return true
	default:
		return false
	}
}

func webhookUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli webhook list [--cursor <cursor>] [--endpoint URL]
  chef-cli webhook get <id> [--endpoint URL]
  chef-cli webhook create --file <path|-> [--idempotency-key KEY] [--dry-run] [--endpoint URL]
  chef-cli webhook update <id> --file <path|-> [--if-match <rev>] [--dry-run] [--endpoint URL]
  chef-cli webhook delete <id> (--yes | --dry-run) [--if-match <rev>] [--endpoint URL]
  chef-cli webhook test <id> [--endpoint URL] [--idempotency-key KEY]
`)
}

// WebhookCommand returns the `chef-cli webhook` command handler.
func (r *Runner) WebhookCommand() func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return r.webhookCmd
}

func (r *Runner) webhookCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		webhookUsage(stderr)
		return fmt.Errorf("webhook requires a subcommand (list, get, create, update, delete, test)")
	}
	if action, remaining, ok := extractCommandAction(args, webhookFlagTakesValue, isWebhookSubcommand); ok {
		switch action {
		case "list":
			return r.runList(ctx, webhookCRUD, remaining, stdout, stderr)
		case "get":
			return r.runGet(ctx, webhookCRUD, remaining, stdout, stderr)
		case "create":
			return r.runCreate(ctx, webhookCRUD, remaining, stdin, stdout, stderr)
		case "update":
			return r.runUpdate(ctx, webhookCRUD, remaining, stdin, stdout, stderr)
		case "delete":
			return r.runDelete(ctx, webhookCRUD, remaining, stdout, stderr)
		case "test":
			return r.webhookTestCmd(ctx, remaining, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, webhookFlagTakesValue) {
		webhookUsage(stdout)
		return nil
	}
	action, _, ok := extractCommandAction(args, webhookFlagTakesValue, nil)
	webhookUsage(stderr)
	if !ok {
		return fmt.Errorf("webhook requires a subcommand (list, get, create, update, delete, test)")
	}
	return fmt.Errorf("unknown webhook subcommand %q (supported: list, get, create, update, delete, test)", action)
}

func (r *Runner) webhookTestCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("webhook test", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("webhook test requires exactly one webhook id")
	}
	id, err := resourceID(fs.Arg(0), "webhook id")
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("webhook-test", *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	client, err := r.dialClient(*endpoint, false)
	if err != nil {
		return err
	}
	return r.execIdempotentPost("/v1/control/webhooks/out/"+id+"/test", key, !explicitKey, false, stdout, func() (*http.Response, error) {
		return client.TestWebhookDestination(ctx, id, &controlsdk.TestWebhookDestinationParams{IdempotencyKey: key})
	})
}
