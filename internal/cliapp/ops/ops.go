// Package ops implements chef-cli operator lifecycle commands (approval, dlq,
// enrollment, register-toolchains).
package ops

import (
	"context"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/clibase"
)

const (
	envControlEndpoint        = clibase.EnvControlEndpoint
	telemetryEndpointFlagHelp = clibase.TelemetryEndpointFlagHelp
)

type (
	transportError  = clibase.TransportError
	httpStatusError = clibase.HTTPStatusError
)

var (
	resolveEndpoint           = clibase.ResolveEndpoint
	apiDo                     = clibase.APIDo
	apiDoRead                 = clibase.APIDoRead
	readBody                  = clibase.ReadBody
	writeBody                 = clibase.WriteBody
	writeJSONLine             = clibase.WriteJSONLine
	responseError             = clibase.ResponseError
	extractCommandAction      = clibase.ExtractCommandAction
	hasCommandHelpArg         = clibase.HasCommandHelpArg
	scanCommandHelpArg        = clibase.ScanCommandHelpArg
	resourceID                = clibase.ResourceID
	normalizeIfMatch          = clibase.NormalizeIfMatch
	applyURL                  = clibase.ApplyURL
	getPath                   = clibase.GetPath
	getJSON                   = clibase.GetJSON
	idGetCmd                  = clibase.IDGetCmd
	resolveIdempotencyKey     = clibase.ResolveIdempotencyKey
	withGeneratedKeyHint      = clibase.WithGeneratedKeyHint
	withCommittedWriteKeyHint = clibase.WithCommittedWriteKeyHint
	resolveTelemetryEndpoint  = clibase.ResolveTelemetryEndpoint
	annotateTelemetry404      = clibase.AnnotateTelemetry404
	telemetryGetPath          = clibase.TelemetryGetPath
	telemetryGetJSONBody      = clibase.TelemetryGetJSONBody
	errHelpShown              = clibase.ErrHelpShown
)

// ApprovalCommand returns the command handler for `chef-cli approval`.
func ApprovalCommand() clibase.CommandFunc { return approvalCmd }

// DLQCommand returns the command handler for `chef-cli dlq`.
func DLQCommand() clibase.CommandFunc { return dlqCmd }

// EnrollmentCommand returns the command handler for `chef-cli enrollment`.
func EnrollmentCommand() clibase.CommandFunc { return enrollmentCmd }

// RegisterToolchainsCommand returns the command handler for `chef-cli register-toolchains`.
func RegisterToolchainsCommand() clibase.CommandFunc { return registerToolchainsCmd }

// BatchCancelCause returns the cancellation cause for a batch operation step.
func BatchCancelCause(ctx context.Context, err error) error { return batchCancelCause(ctx, err) }

// JobApprovalDecision executes `chef-cli job approve` or `chef-cli job reject`.
func JobApprovalDecision(ctx context.Context, verb string, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	return jobApprovalDecisionCmd(ctx, verb, args, stdin, stdout, stderr)
}
