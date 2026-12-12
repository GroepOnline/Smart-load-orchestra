package main

import (
	"context"
	"errors"
	"fmt"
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

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

// webhookIngressResponse is the bounded response the ingress returns to the
// HMAC-authenticated webhook sender. It deliberately omits upstream response
// bodies; job id, idempotency key and machine reason are the evidence.
type webhookIngressResponse struct {
	Result          string                  `json:"result"`
	Error           string                  `json:"error,omitempty"`
	AdmissionReason string                  `json:"admission_reason,omitempty"`
	JobID           string                  `json:"job_id,omitempty"`
	IdempotencyKey  string                  `json:"idempotency_key,omitempty"`
	Decision        *routeDecision          `json:"decision,omitempty"`
	Results         []directAdmissionReport `json:"results,omitempty"`
}

type webhookIngressHandler struct {
	policy     *canaryPolicy
	policyPath string
	secret     []byte
	target     string

	directTrigger      bool
	treeResolver       commitTreeResolver
	workflowClassifier workflowClassifier
	routeInventory     *directRouteInventory
	routeInventoryPath string

	controlTimeout time.Duration
	client         *httpclient.Client
	stderr         io.Writer
}

func (h *webhookIngressHandler) admissionPolicy() (*canaryPolicy, error) {
	if h.policyPath != "" {
		return loadCanaryPolicy(h.policyPath)
	}
	if h.policy == nil {
		return nil, errors.New("webhook ingress policy is not configured")
	}
	return h.policy, nil
}

func (h *webhookIngressHandler) admissionRouteInventory() (*directRouteInventory, error) {
	if h.routeInventoryPath != "" {
		return loadDirectRouteInventory(h.routeInventoryPath)
	}
	if h.routeInventory == nil {
		return nil, errors.New("ci-runners route inventory is not configured")
	}
	return h.routeInventory, nil
}

func (h *webhookIngressHandler) writeIngressJSON(w http.ResponseWriter, status int, body webhookIngressResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := printJSON(w, body); err != nil {
		log := h.stderr
		if log == nil {
			log = os.Stderr
		}
		warn(log, "chef-bridge serve-webhook: write response: %v\n", err)
	}
}

func (h *webhookIngressHandler) writeIngressError(w http.ResponseWriter, status int, code string) {
	h.writeIngressJSON(w, status, webhookIngressResponse{Result: "error", Error: code})
}

func webhookVerificationStatus(err error) int {
	switch {
	case errors.Is(err, githubbridge.ErrPayloadTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, githubbridge.ErrMissingSecret):
		return http.StatusInternalServerError
	case errors.Is(err, githubbridge.ErrMissingSignature),
		errors.Is(err, githubbridge.ErrMalformedSignature),
		errors.Is(err, githubbridge.ErrSignatureMismatch):
		return http.StatusUnauthorized
	default:
		return http.StatusBadRequest
	}
}

func admissionIngressStatus(report admissionReport, exitCode int) int {
	if exitCode == 0 {
		if report.AdmissionReason == "admission_posted" {
			return http.StatusOK
		}
		return http.StatusAccepted
	}
	switch report.AdmissionReason {
	case "lifecycle_missing", "lifecycle_conflict", "lifecycle_invalid", "run_identity_missing":
		return http.StatusBadRequest
	case "admission_mapping_missing", "shadow_handoff_blocked", "admission_endpoint_invalid", "control_policy_endpoint_unverified", "control_policy_invalid", "control_policy_dispatch_mismatch":
		return http.StatusInternalServerError
	default:
		return http.StatusBadGateway
	}
}

// ServeHTTP authenticates the raw GitHub delivery before parsing it, injects
// the delivery id from the transport headers, and routes workflow_job plus
// explicitly enabled direct source events through their canonical admission
// paths. Stable canonical idempotency is intentional: a retried delivery may
// POST again after a crash, but the control plane converges it to the same job.
func (h *webhookIngressHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		h.writeIngressError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	payload, err := githubbridge.VerifyRequest(r, h.secret)
	if err != nil {
		h.writeIngressError(w, webhookVerificationStatus(err), "webhook_verification_failed")
		return
	}
	deliveryID := strings.TrimSpace(githubbridge.DeliveryID(r))
	if deliveryID == "" {
		h.writeIngressError(w, http.StatusBadRequest, "delivery_id_missing")
		return
	}
	if !githubDeliveryUUIDPattern.MatchString(deliveryID) {
		h.writeIngressError(w, http.StatusBadRequest, "delivery_id_invalid")
		return
	}
	stderr := h.stderr
	if stderr == nil {
		stderr = io.Discard
	}
	eventType := githubbridge.EventType(r)
	switch {
	case eventType == githubbridge.EventWorkflowJob:
		h.serveWorkflowJob(r.Context(), w, payload, deliveryID, stderr)
	case h.directTrigger && (eventType == "push" || eventType == "pull_request" || eventType == "merge_group"):
		h.serveDirectTrigger(w, r, eventType, payload, deliveryID, stderr)
	default:
		h.writeIngressJSON(w, http.StatusAccepted, webhookIngressResponse{
			Result:          "skipped",
			AdmissionReason: "event_ignored",
		})
	}
}

func (h *webhookIngressHandler) serveWorkflowJob(ctx context.Context, w http.ResponseWriter, payload []byte, deliveryID string, stderr io.Writer) {
	job, err := decodeWebhookJob(payload)
	if err != nil {
		h.writeIngressError(w, http.StatusBadRequest, "payload_invalid")
		return
	}
	if job.Repo == "" {
		h.writeIngressError(w, http.StatusBadRequest, "repo_missing")
		return
	}
	job.DeliveryID = deliveryID
	policy, err := h.admissionPolicy()
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: invalid selector policy: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "policy_invalid")
		return
	}
	admissionCtx, cancelAdmission := context.WithTimeout(ctx, h.controlTimeout)
	defer cancelAdmission()
	report, exitCode := executeAdmission(admissionCtx, "serve-webhook", policy, job, h.target, h.client, stderr)
	result := "error"
	if exitCode == 0 {
		result = "skipped"
		if report.AdmissionReason == "admission_posted" {
			result = "admitted"
		}
	}
	h.writeIngressJSON(w, admissionIngressStatus(report, exitCode), webhookIngressResponse{
		Result:          result,
		AdmissionReason: report.AdmissionReason,
		JobID:           report.JobID,
		IdempotencyKey:  report.IdempotencyKey,
		Decision:        &report.Decision,
	})
}

func directIngressStatus(reports []directAdmissionReport, exitCode int) int {
	if exitCode == 0 {
		for _, report := range reports {
			if report.AdmissionReason == "admission_posted" {
				return http.StatusOK
			}
		}
		return http.StatusAccepted
	}
	for _, report := range reports {
		switch report.AdmissionReason {
		case "admission_mapping_missing", "shadow_handoff_blocked", "tree_resolver_missing", "route_inventory_missing", "admission_endpoint_invalid", "control_policy_endpoint_unverified", "control_policy_dispatch_mismatch":
			return http.StatusInternalServerError
		}
	}
	return http.StatusBadGateway
}

func directIngressResult(reports []directAdmissionReport, exitCode int) (string, string) {
	if exitCode != 0 {
		for _, report := range reports {
			if report.AdmissionReason != "" {
				return "error", report.AdmissionReason
			}
		}
		return "error", ""
	}
	for _, report := range reports {
		if report.AdmissionReason == "admission_posted" {
			return "admitted", "admission_posted"
		}
	}
	if len(reports) > 0 && reports[0].AdmissionReason != "" {
		return "skipped", reports[0].AdmissionReason
	}
	return "skipped", "no_selector_match"
}

func (h *webhookIngressHandler) serveDirectTrigger(w http.ResponseWriter, r *http.Request, eventType string, payload []byte, deliveryID string, stderr io.Writer) {
	event, err := decodeDirectTriggerEvent(eventType, payload, deliveryID)
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: invalid direct trigger payload: %v\n", err)
		h.writeIngressError(w, http.StatusBadRequest, "direct_payload_invalid")
		return
	}
	if (event.Event == "push" && event.Deleted) || (event.Event == "pull_request" && directPullRequestLifecycleKind(event) == "ignored") || (event.Event == "merge_group" && event.Action != "checks_requested") {
		h.writeIngressJSON(w, http.StatusAccepted, webhookIngressResponse{
			Result:          "skipped",
			AdmissionReason: "lifecycle_not_triggered",
		})
		return
	}
	policy, err := h.admissionPolicy()
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: invalid selector policy: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "policy_invalid")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.controlTimeout)
	defer cancel()
	routeInventory, err := h.admissionRouteInventory()
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: invalid ci-runners route inventory: %v\n", err)
		h.writeIngressError(w, http.StatusInternalServerError, "route_inventory_invalid")
		return
	}
	reports, exitCode := executeDirectAdmissions(ctx, "serve-webhook", policy, event, h.treeResolver, h.workflowClassifier, routeInventory, h.target, h.client, stderr)
	result, reason := directIngressResult(reports, exitCode)
	h.writeIngressJSON(w, directIngressStatus(reports, exitCode), webhookIngressResponse{
		Result:          result,
		AdmissionReason: reason,
		Results:         reports,
	})
}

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
	if strings.ContainsAny(path, "?#{}") || pathpkg.Clean(path) != path {
		return false
	}
	return strings.IndexFunc(path, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) < 0
}

func secureGitHubAPIURL(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" {
		return false
	}
	if parsed.Scheme == "https" {
		return true
	}
	if parsed.Scheme != "http" {
		return false
	}
	host := parsed.Hostname()
	return host == "localhost" || host == "127.0.0.1" || host == "::1"
}

func validateDirectTriggerOptions(opts serveWebhookOptions) error {
	if !opts.directTrigger {
		return nil
	}
	if opts.githubAPIURL == "" || opts.githubTokenFile == "" || opts.routeInventory == "" || opts.classifierCommand == "" {
		return errors.New("--direct-trigger requires --github-api-url, --github-token-file, --route-inventory and --classifier-command")
	}
	if !secureGitHubAPIURL(opts.githubAPIURL) {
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
	fs := newFlagSet("serve-webhook", stderr)
	opts := serveWebhookOptions{}
	listen := fs.String("listen", "", "TCP listen address for the webhook ingress (required)")
	path := fs.String("path", "", "exact webhook URL path, for example /github/workflow_job (required)")
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	secretFile := fs.String("webhook-secret-file", "", "path to the GitHub webhook HMAC secret file (required)")
	endpointFlag := fs.String("endpoint", "", "control-plane base or jobs endpoint URL (overrides "+envControlEndpoint+")")
	readTimeout := fs.Duration("read-timeout", 0, "ingress header/body read timeout (required)")
	writeTimeout := fs.Duration("write-timeout", 0, "response write budget after bounded read and control time (required)")
	idleTimeout := fs.Duration("idle-timeout", 0, "keep-alive idle timeout (required)")
	controlTimeout := fs.Duration("control-timeout", 0, "total upstream admission timeout, including direct commit-tree resolution (required)")
	shutdownTimeout := fs.Duration("shutdown-timeout", 0, "graceful shutdown timeout (required)")
	directTrigger := fs.Bool("direct-trigger", false, "enable signed push/pull_request/merge_group admission for artifact/cache-free local evidence")
	githubAPIURL := fs.String("github-api-url", "", "GitHub REST API base URL used to resolve exact commit trees for direct triggers")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub API token used for direct commit-tree resolution")
	routeInventory := fs.String("route-inventory", "", "path to the ci-runners inventory/workflow-routing.json contract mirror (required with --direct-trigger)")
	classifierCommand := fs.String("classifier-command", "", "absolute path to the ci-runners exact workflow classification command wrapper (required with --direct-trigger)")
	if code := parseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge serve-webhook: unexpected arguments: %v\n", fs.Args())
		return opts, 1
	}
	opts.listen = strings.TrimSpace(*listen)
	opts.path = strings.TrimSpace(*path)
	opts.policyPath = strings.TrimSpace(*policyPath)
	opts.secretFile = strings.TrimSpace(*secretFile)
	opts.readTimeout = *readTimeout
	opts.writeTimeout = *writeTimeout
	opts.idleTimeout = *idleTimeout
	opts.controlTimeout = *controlTimeout
	opts.shutdownTimeout = *shutdownTimeout
	opts.directTrigger = *directTrigger
	opts.githubAPIURL = strings.TrimSpace(*githubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(*githubTokenFile)
	opts.routeInventory = strings.TrimSpace(*routeInventory)
	opts.classifierCommand = strings.TrimSpace(*classifierCommand)
	if err := validateServeWebhookOptions(opts); err != nil {
		warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return opts, 1
	}
	endpoint := strings.TrimSpace(*endpointFlag)
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		warn(stderr, "chef-bridge serve-webhook: endpoint is required (set --endpoint or %s)\n", envControlEndpoint)
		return opts, 1
	}
	target, err := controlEndpointURL(endpoint, false)
	if err == nil {
		target, err = canonicalJobsEndpoint(target)
	}
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: %v\n", redactUserInfo(err.Error()))
		return opts, 1
	}
	opts.target = target
	return opts, -1
}

func newWebhookMux(path string, handler http.Handler) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle(path, handler)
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

func readWebhookSecretFile(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read webhook secret file: %w", err)
	}
	secret := strings.TrimRight(string(raw), "\r\n")
	if secret == "" {
		return nil, errors.New("webhook secret file is empty")
	}
	return []byte(secret), nil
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
		warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		warn(stderr, "chef-bridge serve-webhook: shutdown: %v\n", err)
		return 1
	}
	return 0
}

func cmdServeWebhook(args []string, stdout, stderr io.Writer) int {
	opts, code := parseServeWebhookOptions(args, stderr)
	if code >= 0 {
		return code
	}
	if _, err := loadCanaryPolicy(opts.policyPath); err != nil {
		warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	}
	secret, err := readWebhookSecretFile(opts.secretFile)
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: %v\n", err)
		return 1
	}
	var resolver commitTreeResolver
	var classifier workflowClassifier
	if opts.directTrigger {
		if _, inventoryErr := loadDirectRouteInventory(opts.routeInventory); inventoryErr != nil {
			warn(stderr, "chef-bridge serve-webhook: %v\n", inventoryErr)
			return 1
		}
		token, tokenErr := readWebhookSecretFile(opts.githubTokenFile)
		if tokenErr != nil {
			warn(stderr, "chef-bridge serve-webhook: read github token file: %v\n", tokenErr)
			return 1
		}
		resolver, err = githubbridge.NewChecksClient(opts.githubAPIURL, string(token), version, opts.controlTimeout)
		if err != nil {
			warn(stderr, "chef-bridge serve-webhook: configure github commit tree resolver: %v\n", err)
			return 1
		}
		classifier, err = newCommandWorkflowClassifier(opts.classifierCommand, string(token))
		if err != nil {
			warn(stderr, "chef-bridge serve-webhook: configure workflow classifier: %v\n", err)
			return 1
		}
	}
	client, err := newControlClient(opts.controlTimeout)
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: %v\n", err)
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
	mux := newWebhookMux(opts.path, handler)
	listener, err := net.Listen("tcp", opts.listen)
	if err != nil {
		warn(stderr, "chef-bridge serve-webhook: listen: %v\n", err)
		return 1
	}
	server := newWebhookHTTPServer(mux, opts)
	warn(stdout, "chef-bridge webhook ingress listening on %s path=%s\n", listener.Addr(), opts.path)
	return runWebhookHTTPServer(server, listener, opts.shutdownTimeout, stderr)
}
