package direct

import (
	"time"

	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

// EnvBridgeConfig is the optional environment variable pointing to a versioned
// Class-C JSON webhook ingress configuration file.
const EnvBridgeConfig = "CHEF_BRIDGE_CONFIG"

// WebhookFileConfig is the versioned Class-C JSON configuration for
// `chef-bridge serve-webhook` (matching the configs/relay.json pattern).
type WebhookFileConfig = bridgepolicy.WebhookFileConfig

// LoadWebhookFileConfig reads, strictly decodes, and validates a versioned
// Class-C JSON webhook config file. Relative policy_path and
// webhook_secret_file entries are resolved against the config file directory.
func LoadWebhookFileConfig(path string) (WebhookFileConfig, error) {
	return bridgepolicy.LoadWebhookFileConfig(path)
}

func decodeWebhookFileConfig(raw []byte) (WebhookFileConfig, error) {
	return bridgepolicy.DecodeWebhookFileConfig(raw)
}

func applyWebhookFileDefaults(c WebhookFileConfig, opts *serveWebhookOptions, endpoint *string) {
	opts.listen = c.Listen
	opts.path = c.Path
	opts.policyPath = c.PolicyPath
	opts.secretFile = c.WebhookSecretFile
	opts.readTimeout = time.Duration(c.ReadTimeoutMS) * time.Millisecond
	opts.writeTimeout = time.Duration(c.WriteTimeoutMS) * time.Millisecond
	opts.idleTimeout = time.Duration(c.IdleTimeoutMS) * time.Millisecond
	opts.controlTimeout = time.Duration(c.ControlTimeoutMS) * time.Millisecond
	opts.shutdownTimeout = time.Duration(c.ShutdownTimeoutMS) * time.Millisecond
	if c.Endpoint != "" {
		*endpoint = c.Endpoint
	}
}
