package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/evidencepublish"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

type publishEvidenceOptions struct {
	controlURL         string
	telemetryURL       string
	githubAPIURL       string
	githubTokenFile    string
	cursorFile         string
	leaseKey           string
	leaseHolderID      string
	leaseTTL           time.Duration
	leaseRenewInterval time.Duration
	maxEvents          int
	httpTimeout        time.Duration
}

func parsePublishEvidenceOptions(args []string, stderr io.Writer) (publishEvidenceOptions, int) {
	fs := NewFlagSet("publish-local-evidence", stderr)
	controlURL := fs.String("control-url", "", "control-plane base URL")
	telemetryURL := fs.String("telemetry-url", "", "telemetry-plane base URL")
	githubAPIURL := fs.String("github-api-url", githubbridge.DefaultAPIBaseURL, "GitHub REST API base URL")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub Checks token")
	cursorFile := fs.String("cursor-file", "", "durable local evidence cursor file")
	leaseKey := fs.String("lease-key", "", "worker lease key matching worker:<component>:<duty>")
	leaseHolderID := fs.String("lease-holder-id", "", "unique lease holder identity for this projector replica")
	leaseTTL := fs.Duration("lease-ttl", 0, "worker lease TTL")
	leaseRenewInterval := fs.Duration("lease-renew-interval", 0, "worker lease renewal interval")
	maxEvents := fs.Int("max-events", 500, "maximum number of telemetry events to process per batch")
	httpTimeout := fs.Duration("http-timeout", 10*time.Second, "bounded outbound HTTP timeout")
	if code := ParseFlags(fs, args); code >= 0 {
		return publishEvidenceOptions{}, code
	}
	opts := publishEvidenceOptions{
		controlURL:         *controlURL,
		telemetryURL:       *telemetryURL,
		githubAPIURL:       *githubAPIURL,
		githubTokenFile:    *githubTokenFile,
		cursorFile:         *cursorFile,
		leaseKey:           *leaseKey,
		leaseHolderID:      *leaseHolderID,
		leaseTTL:           *leaseTTL,
		leaseRenewInterval: *leaseRenewInterval,
		maxEvents:          *maxEvents,
		httpTimeout:        *httpTimeout,
	}
	for _, item := range []struct {
		name  string
		value string
	}{
		{"control-url", opts.controlURL},
		{"telemetry-url", opts.telemetryURL},
		{"github-token-file", opts.githubTokenFile},
		{"cursor-file", opts.cursorFile},
		{"lease-key", opts.leaseKey},
		{"lease-holder-id", opts.leaseHolderID},
	} {
		if strings.TrimSpace(item.value) == "" {
			Warn(stderr, "chef-bridge publish-local-evidence: --%s is required\n", item.name)
			return publishEvidenceOptions{}, 1
		}
	}
	if opts.maxEvents < 1 || opts.maxEvents > 10000 {
		Warn(stderr, "chef-bridge publish-local-evidence: --max-events must be in [1,10000] (per-batch limit)\n")
		return publishEvidenceOptions{}, 1
	}
	if opts.leaseTTL <= 0 || opts.leaseRenewInterval <= 0 || opts.leaseRenewInterval*2 > opts.leaseTTL {
		Warn(stderr, "chef-bridge publish-local-evidence: --lease-ttl must be positive and at least twice --lease-renew-interval\n")
		return publishEvidenceOptions{}, 1
	}
	if opts.httpTimeout <= 0 {
		Warn(stderr, "chef-bridge publish-local-evidence: --http-timeout must be positive\n")
		return publishEvidenceOptions{}, 1
	}
	if opts.leaseTTL <= 2*opts.httpTimeout+opts.leaseRenewInterval {
		Warn(stderr, "chef-bridge publish-local-evidence: --lease-ttl must exceed twice --http-timeout plus --lease-renew-interval\n")
		return publishEvidenceOptions{}, 1
	}
	return opts, -1
}

func loadEvidenceCursor(path string) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read cursor file: %w", err)
	}
	cursor := strings.TrimSpace(string(raw))
	if strings.ContainsAny(cursor, "\x00\r\n") {
		return "", errors.New("cursor file is malformed")
	}
	return cursor, nil
}

func evidenceCursorSaver(path string) func(string) error {
	return func(cursor string) error {
		if cursor == "" || strings.ContainsAny(cursor, "\x00\r\n") {
			return errors.New("refusing to persist malformed evidence cursor")
		}
		dir := filepath.Dir(path)
		tmp, err := os.CreateTemp(dir, ".smart-ci-cursor-*")
		if err != nil {
			return err
		}
		tmpName := tmp.Name()
		defer func() { _ = os.Remove(tmpName) }()
		if err := tmp.Chmod(0o600); err != nil {
			_ = tmp.Close()
			return err
		}
		if _, err := io.WriteString(tmp, cursor+"\n"); err != nil {
			_ = tmp.Close()
			return err
		}
		if err := tmp.Sync(); err != nil {
			_ = tmp.Close()
			return err
		}
		if err := tmp.Close(); err != nil {
			return err
		}
		return os.Rename(tmpName, path)
	}
}

type publishEvidenceReport struct {
	Scanned       int            `json:"scanned"`
	Published     int            `json:"published"`
	Skipped       int            `json:"skipped"`
	LastCursor    string         `json:"last_cursor"`
	SkipReasons   map[string]int `json:"skip_reasons,omitempty"`
	CheckName     string         `json:"check_name"`
	TerminalError bool           `json:"terminal_error"`
}

func CmdPublishLocalEvidence(args []string, stdout, stderr io.Writer) int {
	opts, code := parsePublishEvidenceOptions(args, stderr)
	if code >= 0 {
		return code
	}
	tokenBytes, err := ReadSecretFile(opts.githubTokenFile)
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: read github token: %v\n", err)
		return 1
	}
	tokens, err := BridgeTokenSource()
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: auth token source: %v\n", err)
		return 1
	}
	control, err := evidencepublish.NewAPIClientWithTokenSource(opts.controlURL, tokens, Version(), opts.httpTimeout)
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: control client: %v\n", err)
		return 1
	}
	telemetry, err := evidencepublish.NewAPIClientWithTokenSource(opts.telemetryURL, tokens, Version(), opts.httpTimeout)
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: telemetry client: %v\n", err)
		return 1
	}
	checks, err := githubbridge.NewChecksClient(opts.githubAPIURL, strings.TrimSpace(string(tokenBytes)), Version(), opts.httpTimeout)
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: checks client: %v\n", err)
		return 1
	}
	cursor, err := loadEvidenceCursor(opts.cursorFile)
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: %v\n", err)
		return 1
	}
	publisher := &evidencepublish.Publisher{Control: control, Telemetry: telemetry, Checks: checks, DetailsBaseURL: opts.telemetryURL}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	guard, err := evidencepublish.AcquireSingletonLease(ctx, control, evidencepublish.SingletonLeaseConfig{
		Key:           opts.leaseKey,
		HolderID:      opts.leaseHolderID,
		TTL:           opts.leaseTTL,
		RenewInterval: opts.leaseRenewInterval,
	})
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: acquire singleton lease: %v\n", err)
		return 1
	}
	var result evidencepublish.BatchResult
	err = guard.Run(ctx, func(runCtx context.Context) error {
		var batchErr error
		result, batchErr = evidencepublish.ProcessBatch(runCtx, telemetry, publisher, cursor, opts.maxEvents, evidenceCursorSaver(opts.cursorFile))
		return batchErr
	})
	report := publishEvidenceReport{
		Scanned:       result.Scanned,
		Published:     result.Published,
		Skipped:       result.Skipped,
		LastCursor:    result.LastCursor,
		SkipReasons:   result.SkipReasons,
		CheckName:     evidencepublish.CheckName,
		TerminalError: result.TerminalError,
	}
	raw, marshalErr := json.Marshal(report)
	if marshalErr != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: marshal report: %v\n", marshalErr)
		return 1
	}
	_, _ = stdout.Write(append(raw, '\n'))
	if err != nil {
		Warn(stderr, "chef-bridge publish-local-evidence: %v\n", Redact(err.Error(), strings.TrimSpace(string(tokenBytes))))
		return 1
	}
	return 0
}
