package cliapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/spf13/pflag"
)

const (
	telemetryEndpointFlagHelp = "telemetry plane base URL (overrides " + envTelemetryEndpoint + "; falls back to " + envControlEndpoint + ")"
	telemetry404Hint          = "hint: this request fell back to " + envControlEndpoint + "; in split-plane deployments set " + envTelemetryEndpoint + " or pass --endpoint"
)

type resolvedEndpoint struct {
	baseURL         string
	controlFallback bool
}

// resolveTelemetryEndpoint returns the trimmed telemetry-plane base URL.
// Precedence is strict: --endpoint flag first, CHEF_TELEMETRY_ENDPOINT second,
// and CHEF_CONTROL_ENDPOINT third. controlFallback is true only when neither
// --endpoint nor CHEF_TELEMETRY_ENDPOINT was provided and CHEF_CONTROL_ENDPOINT
// was used.
func resolveTelemetryEndpoint(flagValue string) (resolvedEndpoint, error) {
	endpoint := flagValue
	controlFallback := false
	if endpoint == "" {
		endpoint = os.Getenv(envTelemetryEndpoint)
	}
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
		controlFallback = endpoint != ""
	}
	if endpoint == "" {
		return resolvedEndpoint{}, fmt.Errorf(
			"no telemetry endpoint: pass --endpoint, set %s, or set %s",
			envTelemetryEndpoint,
			envControlEndpoint,
		)
	}
	normalized, err := validateEndpointURL("telemetry", endpoint)
	if err != nil {
		return resolvedEndpoint{}, err
	}
	return resolvedEndpoint{
		baseURL:         normalized,
		controlFallback: controlFallback,
	}, nil
}

// annotateTelemetry404 appends split-plane routing guidance when a telemetry
// request that fell back to CHEF_CONTROL_ENDPOINT receives HTTP 404.
func annotateTelemetry404(err error, controlFallback bool) error {
	if !controlFallback || err == nil {
		return err
	}
	var statusErr *httpStatusError
	if !errors.As(err, &statusErr) || statusErr.statusCode != http.StatusNotFound {
		return err
	}
	return &httpStatusError{
		statusCode: statusErr.statusCode,
		msg:        statusErr.msg + " (" + telemetry404Hint + ")",
	}
}

func telemetryGetPath(ctx context.Context, endpoint string, controlFallback bool, path string, stdout io.Writer) error {
	return annotateTelemetry404(getPath(ctx, endpoint, path, stdout), controlFallback)
}

func telemetryGetJSONBody(ctx context.Context, endpoint string, controlFallback bool, path string) ([]byte, error) {
	body, err := getJSONBody(ctx, endpoint, path)
	return body, annotateTelemetry404(err, controlFallback)
}

func telemetryIDGetCmd(name, template string) commandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
		fs.SetOutput(stderr)
		endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, pflag.ErrHelp) {
				return nil
			}
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("%s requires exactly one id", name)
		}
		id, err := resourceID(fs.Arg(0), name+" id")
		if err != nil {
			return err
		}
		ep, err := resolveTelemetryEndpoint(*endpoint)
		if err != nil {
			return err
		}
		return telemetryGetPath(ctx, ep.baseURL, ep.controlFallback, strings.Replace(template, "{id}", id, 1), stdout)
	}
}
