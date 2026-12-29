package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/GroepOnline/Smart-load-orchestra/internal/mcpadapter"
)

func mcpCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("mcp", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	telemetryEndpoint := fs.String("telemetry-endpoint", "", "telemetry plane base URL (env "+envTelemetryEndpoint+"; falls back to control endpoint)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("mcp does not accept positional arguments: %v", fs.Args())
	}
	controlEP, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	telemetryEP, err := resolveMCPTelemetryEndpoint(*telemetryEndpoint, controlEP)
	if err != nil {
		return err
	}
	client, err := httpclient.New("cli", cliVersion())
	if err != nil {
		return fmt.Errorf("init http client: %w", err)
	}
	ts, err := cliTokenSource(ctx)
	if err != nil {
		return fmt.Errorf("init auth token source: %w", err)
	}
	srv := mcpadapter.NewServer(mcpadapter.ServerConfig{
		Version:          cliVersion(),
		DefaultRequestFn: newCLIMCPRequestFunc(client, ts, controlEP, telemetryEP),
	})
	return srv.ServeStdio(ctx, stdin, stdout)
}

func resolveMCPTelemetryEndpoint(flagValue, controlEP string) (string, error) {
	raw := flagValue
	if raw == "" {
		raw = os.Getenv(envTelemetryEndpoint)
	}
	if raw == "" {
		return controlEP, nil
	}
	return validateEndpointURL("telemetry", raw)
}

func newCLIMCPRequestFunc(client auth.Doer, ts auth.TokenSource, controlEP, telemetryEP string) mcpadapter.RequestFunc {
	return func(ctx context.Context, req mcpadapter.APIRequest) (mcpadapter.APIResponse, error) {
		baseURL := controlEP
		if req.Plane == mcpadapter.PlaneTelemetry {
			baseURL = telemetryEP
		}
		targetURL := baseURL + req.Path
		res, usedToken, err := auth.DoWithAuthRetry(ctx, ts, func(tok string) (*http.Request, error) {
			var rdr io.Reader
			if len(req.Body) > 0 {
				rdr = bytes.NewReader(req.Body)
			}
			httpReq, reqErr := http.NewRequestWithContext(ctx, req.Method, targetURL, rdr)
			if reqErr != nil {
				return nil, fmt.Errorf("build %s %s request: %w", req.Method, req.Path, reqErr)
			}
			httpReq.Header.Set("Accept", "application/json")
			if len(req.Body) > 0 {
				httpReq.Header.Set("Content-Type", "application/json")
			}
			if tok != "" {
				httpReq.Header.Set("Authorization", "Bearer "+tok)
			}
			for name, values := range req.Headers {
				for _, value := range values {
					httpReq.Header.Set(name, value)
				}
			}
			return httpReq, nil
		}, client.Do)
		if err != nil {
			return mcpadapter.APIResponse{}, &transportError{
				msg:   fmt.Sprintf("%s request failed: %s", req.Method, redactCredentialWith(ts, err.Error(), usedToken)),
				cause: sanitizedTransportCause(err),
			}
		}
		body, err := readBody(res)
		if err != nil {
			return mcpadapter.APIResponse{}, err
		}
		return mcpadapter.APIResponse{
			StatusCode: res.StatusCode,
			Headers:    res.Header.Clone(),
			Body:       body,
		}, nil
	}
}
