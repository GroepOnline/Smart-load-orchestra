package direct

import (
	"context"
	"errors"
	"flag"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	pathpkg "path"
	"strings"
	"syscall"
	"time"
	"unicode"
)

type serveWebhookOptions struct {
	listen            string
	path              string
	policyPath        string
	secretFile        string
	target            string
	directTrigger     bool
	githubAPIURL      string
	githubTokenFile   string
	routeInventory    string
	classifierCommand string
	readTimeout       time.Duration
	writeTimeout      time.Duration
	idleTimeout       time.Duration
	controlTimeout    time.Duration
	shutdownTimeout   time.Duration
}

func validIngressPath(path string) bool {
	if !strings.HasPrefix(path, "/") || path == "/" || strings.HasSuffix(path, "/") {
		return false
	}
	if path == "/healthz" || path == "/readyz" {
		return false
	}
	if strings.ContainsAny(path, "?#{}") || pathpkg.Clean(path) != path {
		return false
	}
	return strings.IndexFunc(path, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}

func validateDirectTriggerOptions(opts serveWebhookOptions) error {
	if !opts.directTrigger {
		return nil
	}
	if opts.githubAPIURL == "" || opts.githubTokenFile == "" || opts.routeInventory == "" || opts.classifierCommand == "" {
		return errors.New("--direct-trigger requires --github-api-url, --github-token-file, --route-inventory and --classifier-command")
	}
	if !bridgecontrol.SecureGitHubAPIURL(opts.githubAPIURL) {
		return errors.New("--github-api-url must use https, or http only on loopback for tests")
	}
	return nil
}

func validateServeWebhookOptions(opts serveWebhookOptions) error {
	if opts.listen == "" || opts.path == "" || opts.policyPath == "" || opts.secretFile == "" {
		return errors.New("--listen, --path, --policy and --webhook-secret-file are required")
	}
	if !validIngressPath(opts.path) {
		return errors.New("--path must be a clean exact non-root slash path without whitespace, wildcard braces, query or fragment")
	}
	if opts.readTimeout <= 0 || opts.writeTimeout <= 0 || opts.idleTimeout <= 0 || opts.controlTimeout <= 0 || opts.shutdownTimeout <= 0 {
		return errors.New("--read-timeout, --write-timeout, --idle-timeout, --control-timeout and --shutdown-timeout must be positive")
	}
	if err := validateDirectTriggerOptions(opts); err != nil {
		return err
	}
	maxDuration := time.Duration(1<<63 - 1)
	if opts.readTimeout > maxDuration-opts.controlTimeout-opts.writeTimeout {
		return errors.New("--read-timeout plus --control-timeout plus --write-timeout overflows the write deadline")
	}
	return nil
}

func parseServeWebhookOptions(args []string, stderr io.Writer) (serveWebhookOptions, int) {
	fs := bridgecontrol.NewFlagSet("serve-webhook", stderr)
	opts := serveWebhookOptions{}
	configPath := fs.String("config", "", "path to Class-C webhook bridge JSON config (env "+EnvBridgeConfig+")")
	listen := fs.String("listen", "", "TCP listen address for the webhook ingress (required unless set in --config)")
	path := fs.String("path", "", "exact webhook URL path, for example /github/workflow_job (required unless set in --config)")
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required unless set in --config)")
	secretFile := fs.String("webhook-secret-file", "", "path to the GitHub webhook HMAC secret file (required unless set in --config)")
	endpointFlag := fs.String("endpoint", "", "control-plane base or jobs endpoint URL (overrides --config and "+bridgecontrol.EnvControlEndpoint+")")
	readTimeout := fs.Duration("read-timeout", 0, "ingress header/body read timeout (required unless set in --config)")
	writeTimeout := fs.Duration("write-timeout", 0, "response write budget after bounded read and control time (required unless set in --config)")
	idleTimeout := fs.Duration("idle-timeout", 0, "keep-alive idle timeout (required unless set in --config)")
	controlTimeout := fs.Duration("control-timeout", 0, "total upstream admission timeout, including direct commit-tree resolution (required unless set in --config)")
	shutdownTimeout := fs.Duration("shutdown-timeout", 0, "graceful shutdown timeout (required unless set in --config)")
	directTrigger := fs.Bool("direct-trigger", false, "enable signed push/pull_request/merge_group admission for artifact/cache-free local evidence")
	githubAPIURL := fs.String("github-api-url", "", "GitHub REST API base URL used to resolve exact commit trees for direct triggers")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub API token used for direct commit-tree resolution")
	routeInventory := fs.String("route-inventory", "", "path to the ci-runners inventory/workflow-routing.json contract mirror (required with --direct-trigger)")
	classifierCommand := fs.String("classifier-command", "", "absolute path to the ci-runners exact workflow classification command wrapper (required with --direct-trigger)")
	if code := bridgecontrol.ParseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: unexpected arguments: %v\n", fs.Args())
		return opts, 1
	}
	endpoint := ""
	effectiveConfig := strings.TrimSpace(*configPath)
	if effectiveConfig == "" {
		effectiveConfig = strings.TrimSpace(os.Getenv(EnvBridgeConfig))
	}
	if effectiveConfig != "" {
		fileCfg, err := LoadWebhookFileConfig(effectiveConfig)
		if err != nil {
			bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
			return opts, 1
		}
		fileCfg.applyDefaults(&opts, &endpoint)
	}
	visited := visitedFlags(fs)
	overrideString(visited, "listen", *listen, &opts.listen)
	overrideString(visited, "path", *path, &opts.path)
	overrideString(visited, "policy", *policyPath, &opts.policyPath)
	overrideString(visited, "webhook-secret-file", *secretFile, &opts.secretFile)
	overrideDuration(visited, "read-timeout", *readTimeout, &opts.readTimeout)
	overrideDuration(visited, "write-timeout", *writeTimeout, &opts.writeTimeout)
	overrideDuration(visited, "idle-timeout", *idleTimeout, &opts.idleTimeout)
	overrideDuration(visited, "control-timeout", *controlTimeout, &opts.controlTimeout)
	overrideDuration(visited, "shutdown-timeout", *shutdownTimeout, &opts.shutdownTimeout)
	opts.directTrigger = *directTrigger
	opts.githubAPIURL = strings.TrimSpace(*githubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(*githubTokenFile)
	opts.routeInventory = strings.TrimSpace(*routeInventory)
	opts.classifierCommand = strings.TrimSpace(*classifierCommand)
	if err := validateServeWebhookOptions(opts); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return opts, 1
	}
	if visited["endpoint"] {
		endpoint = strings.TrimSpace(*endpointFlag)
	}
	if endpoint == "" {
		endpoint = os.Getenv(bridgecontrol.EnvControlEndpoint)
	}
	if endpoint == "" {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: endpoint is required (set --endpoint, config endpoint, or %s)\n", bridgecontrol.EnvControlEndpoint)
		return opts, 1
	}
	target, err := bridgecontrol.ControlEndpointURL(endpoint, false)
	if err == nil {
		target, err = bridgecontrol.CanonicalJobsEndpoint(target)
	}
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", bridgecontrol.RedactUserInfo(err.Error()))
		return opts, 1
	}
	opts.target = target
	return opts, -1
}

func visitedFlags(fs *flag.FlagSet) map[string]bool {
	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})
	return visited
}

func overrideString(visited map[string]bool, name, value string, dst *string) {
	if visited[name] {
		*dst = strings.TrimSpace(value)
	}
}

func overrideDuration(visited map[string]bool, name string, value time.Duration, dst *time.Duration) {
	if visited[name] {
		*dst = value
	}
}

const (
	defaultBridgeReadyTimeout = 5 * time.Second
	maxReadyDrainBytes        = 4096
)

func controlReadyzEndpoint(target string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(target))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", errors.New("control plane endpoint not configured")
	}
	u.User = nil
	u.RawQuery = ""
	u.Fragment = ""
	const jobsPath = "/v1/control/jobs"
	if prefix, found := strings.CutSuffix(u.Path, jobsPath); found {
		u.Path = prefix + "/readyz"
	} else {
		u.Path = "/readyz"
	}
	return u.String(), nil
}

func (h *webhookIngressHandler) checkControlPlaneReady(ctx context.Context) error {
	if h.client == nil {
		return errors.New("control plane client not configured")
	}
	readyURL, err := controlReadyzEndpoint(h.target)
	if err != nil {
		return err
	}
	timeout := h.controlTimeout
	if timeout <= 0 {
		timeout = defaultBridgeReadyTimeout
	}
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, readyURL, nil)
	if err != nil {
		return errors.New("control plane probe request invalid")
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return errors.New("control plane unreachable")
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxReadyDrainBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("control plane readyz returned status %d", resp.StatusCode)
	}
	return nil
}

func newBridgeHealth(h *webhookIngressHandler) *observability.Health {
	health, err := observability.NewHealth([]string{"bridge"}, []observability.Check{
		{
			Name: "canary_policy",
			Func: func(context.Context) error {
				if _, policyErr := h.admissionPolicy(); policyErr != nil {
					return errors.New("canary policy invalid or unavailable")
				}
				return nil
			},
		},
		{
			Name: "control_plane",
			Func: h.checkControlPlaneReady,
		},
	})
	if err != nil {
		panic(err)
	}
	return health
}

func newWebhookMux(path string, handler http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	if h, ok := handler.(*webhookIngressHandler); ok && h != nil {
		health := newBridgeHealth(h)
		mux.HandleFunc("GET /healthz", health.Live)
		mux.HandleFunc("GET /readyz", health.Ready)
	}
	return mux
}

// newWebhookHTTPServer reserves the explicit bounded body-read and
// control-plane admission time inside Go's write deadline. WriteTimeout in
// net/http starts after request headers, so using only writeTimeout here could
// expire before the upstream admission result can be written.
func newWebhookHTTPServer(handler http.Handler, opts serveWebhookOptions) *http.Server {
	return &http.Server{
		Addr:              opts.listen,
		Handler:           handler,
		ReadHeaderTimeout: opts.readTimeout,
		ReadTimeout:       opts.readTimeout,
		WriteTimeout:      opts.readTimeout + opts.controlTimeout + opts.writeTimeout,
		IdleTimeout:       opts.idleTimeout,
	}
}

func runWebhookHTTPServer(server *http.Server, listener net.Listener, shutdownTimeout time.Duration, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	errCh := make(chan error, 1)
	go func() { errCh <- server.Serve(listener) }()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return 0
		}
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: shutdown: %v\n", err)
		return 1
	}
	return 0
}

func CmdServeWebhook(args []string, stdout, stderr io.Writer) int {
	opts, code := parseServeWebhookOptions(args, stderr)
	if code >= 0 {
		return code
	}
	if _, err := bridgepolicy.LoadCanaryPolicy(opts.policyPath); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	}
	secret, err := bridgecontrol.ReadSecretFile(opts.secretFile)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	}
	var resolver bridgepolicy.CommitTreeResolver
	var classifier bridgeworkflow.WorkflowClassifier
	if opts.directTrigger {
		if _, inventoryErr := bridgepolicy.LoadDirectRouteInventory(opts.routeInventory); inventoryErr != nil {
			bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", inventoryErr)
			return 1
		}
		token, tokenErr := bridgecontrol.ReadSecretFile(opts.githubTokenFile)
		if tokenErr != nil {
			bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: read github token file: %v\n", tokenErr)
			return 1
		}
		resolver, err = githubbridge.NewChecksClient(opts.githubAPIURL, string(token), bridgecontrol.Version(), opts.controlTimeout)
		if err != nil {
			bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: configure github commit tree resolver: %v\n", err)
			return 1
		}
		classifier, err = bridgeworkflow.NewCommandWorkflowClassifier(opts.classifierCommand, string(token))
		if err != nil {
			bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: configure workflow classifier: %v\n", err)
			return 1
		}
	}
	client, err := bridgecontrol.NewControlClient(opts.controlTimeout)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	}
	handler := &webhookIngressHandler{
		client:             client,
		policyPath:         opts.policyPath,
		secret:             secret,
		target:             opts.target,
		directTrigger:      opts.directTrigger,
		treeResolver:       resolver,
		workflowClassifier: classifier,
		routeInventoryPath: opts.routeInventory,
		controlTimeout:     opts.controlTimeout,
		stderr:             stderr,
	}
	obsRuntime, err := observability.NewRuntimeFromEnv("bridge", bridgecontrol.Version(), "", stderr)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: observability: %v\n", err)
		return 1
	}
	defer func() {
		drainCtx, drainCancel := context.WithTimeout(context.Background(), opts.shutdownTimeout)
		_ = obsRuntime.Shutdown(drainCtx)
		drainCancel()
	}()
	mux := newWebhookMux(opts.path, handler)
	var lc net.ListenConfig
	listener, err := lc.Listen(context.Background(), "tcp", opts.listen)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge serve-webhook: listen: %v\n", err)
		return 1
	}
	server := newWebhookHTTPServer(obsRuntime.WrapHTTP(mux), opts)
	bridgecontrol.Warn(stdout, "chef-bridge webhook ingress listening on %s path=%s\n", listener.Addr(), opts.path)
	return runWebhookHTTPServer(server, listener, opts.shutdownTimeout, stderr)
}
