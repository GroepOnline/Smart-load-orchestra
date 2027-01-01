package cluster

import (
	"fmt"
	"os"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

// ResolveActiveContext resolves the active context profile using strict
// precedence: explicit override arg > process --context flag > CHEF_CONTEXT env
// > current_context in contexts.json. Returns (nil, nil) when no context is
// configured and no explicit override was requested.
func ResolveActiveContext(explicitOverride string) (*ResolvedContext, error) {
	name := strings.TrimSpace(explicitOverride)
	source := "flag"
	if name == "" {
		name = CurrentContextOverride()
	}
	if name == "" {
		name = strings.TrimSpace(os.Getenv(EnvContext))
		if name != "" {
			source = "env"
		}
	}
	cfg, err := LoadContexts()
	if err != nil {
		return nil, err
	}
	explicit := name != ""
	if !explicit {
		name = strings.TrimSpace(cfg.CurrentContext)
		source = "config"
	}
	if name == "" {
		return nil, nil
	}
	prof, ok := cfg.Contexts[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrContextNotFound, name)
	}
	valid, err := prof.Validate()
	if err != nil {
		return nil, fmt.Errorf("invalid context %q: %w", name, err)
	}
	return &ResolvedContext{Name: name, Source: source, Profile: valid}, nil
}

// ResolveControlEndpoint resolves the control-plane base URL with strict
// precedence: explicit flag > CHEF_CONTROL_ENDPOINT > active context.
func ResolveControlEndpoint(flagValue, envControlName string) (string, error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		return ValidateURL("control", v)
	}
	if v := strings.TrimSpace(os.Getenv(envControlName)); v != "" {
		return ValidateURL("control", v)
	}
	active, err := ResolveActiveContext("")
	if err != nil {
		return "", err
	}
	if active != nil && active.Profile.ControlEndpoint != "" {
		return ValidateURL("control", active.Profile.ControlEndpoint)
	}
	return "", fmt.Errorf("no control endpoint: pass --endpoint, set %s, or run 'chef-cli login --endpoint <url>'", envControlName)
}

// ResolveTelemetryEndpoint resolves the telemetry-plane base URL with strict
// precedence: explicit flag > CHEF_TELEMETRY_ENDPOINT > CHEF_CONTROL_ENDPOINT
// > active context telemetry_endpoint > active context control_endpoint.
func ResolveTelemetryEndpoint(flagValue, envTelemetryName, envControlName string) (baseURL string, controlFallback bool, err error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, false, uErr
	}
	if v := strings.TrimSpace(os.Getenv(envTelemetryName)); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, false, uErr
	}
	if v := strings.TrimSpace(os.Getenv(envControlName)); v != "" {
		u, uErr := ValidateURL("telemetry", v)
		return u, true, uErr
	}
	active, err := ResolveActiveContext("")
	if err != nil {
		return "", false, err
	}
	if active != nil {
		if active.Profile.TelemetryEndpoint != "" {
			u, uErr := ValidateURL("telemetry", active.Profile.TelemetryEndpoint)
			return u, false, uErr
		}
		if active.Profile.ControlEndpoint != "" {
			u, uErr := ValidateURL("telemetry", active.Profile.ControlEndpoint)
			return u, true, uErr
		}
	}
	return "", false, fmt.Errorf(
		"no telemetry endpoint: pass --endpoint, set %s, set %s, or run 'chef-cli login --endpoint <url>'",
		envTelemetryName,
		envControlName,
	)
}

// ActiveFallbackEndpoints returns the active context's control and telemetry
// endpoints for mcpadapter.CLIMCPConfig.FallbackEndpoints.
func ActiveFallbackEndpoints() (controlEP, telemetryEP string, err error) {
	active, err := ResolveActiveContext("")
	if err != nil || active == nil {
		return "", "", err
	}
	return active.Profile.ControlEndpoint, active.Profile.TelemetryEndpoint, nil
}

// ResolveAuthIssuer resolves the OAuth issuer with strict precedence:
// explicit flag > CHEF_AUTH_ISSUER > active context issuer > DefaultAuthIssuer.
func ResolveAuthIssuer(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return strings.TrimRight(v, "/")
	}
	if v := strings.TrimSpace(os.Getenv(auth.EnvAuthIssuer)); v != "" {
		return strings.TrimRight(v, "/")
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.Issuer != "" {
		return strings.TrimRight(active.Profile.Issuer, "/")
	}
	return auth.DefaultAuthIssuer
}

// ResolveAuthClientID resolves the OAuth client ID with strict precedence:
// explicit flag > CHEF_AUTH_CLIENT_ID > active context client_id > DefaultAuthClientID.
func ResolveAuthClientID(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthClientID)); v != "" {
		return v
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.ClientID != "" {
		return active.Profile.ClientID
	}
	return auth.DefaultAuthClientID
}

// ResolveAuthResource resolves the OAuth resource audience with strict precedence:
// explicit flag > CHEF_AUTH_RESOURCE > active context resource > DefaultAuthResource.
func ResolveAuthResource(flagValue, contextOverrideName string) string {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv(pkgauth.EnvAuthResource)); v != "" {
		return v
	}
	if active, err := ResolveActiveContext(contextOverrideName); err == nil && active != nil && active.Profile.Resource != "" {
		return active.Profile.Resource
	}
	return auth.DefaultAuthResource
}

// SaveLoginContext saves or updates a named cluster context after successful
// login and marks it as current_context.
func SaveLoginContext(name string, profile ContextProfile) (string, error) {
	validProfile, err := profile.Validate()
	if err != nil {
		return "", err
	}
	ctxName := strings.TrimSpace(name)
	if ctxName == "" {
		ctxName = DeriveContextName(validProfile.ControlEndpoint)
	}
	ctxName, err = ValidateContextName(ctxName)
	if err != nil {
		return "", err
	}
	cfg, err := LoadContexts()
	if err != nil {
		return "", err
	}
	if existing, ok := cfg.Contexts[ctxName]; ok && validProfile.TelemetryEndpoint == "" && existing.TelemetryEndpoint != "" {
		validProfile.TelemetryEndpoint = existing.TelemetryEndpoint
	}
	cfg.Contexts[ctxName] = validProfile
	cfg.CurrentContext = ctxName
	if err := SaveContexts(cfg); err != nil {
		return "", err
	}
	return ctxName, nil
}
