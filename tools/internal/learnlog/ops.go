package learnlog

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

const (
	// OpsMaxBytes triggers operations.log rotation.
	OpsMaxBytes = 2_000_000
	// OpsKeepLines is the number of trailing lines kept on rotation.
	OpsKeepLines = 1500
	// ExternalQueueCap caps queued webhook JSON files.
	ExternalQueueCap = 1000
	// ExternalFlushBatch is the default batch size for external-flush.
	ExternalFlushBatch = 20
)

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func truncateStr(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	if len(s) <= maxLen {
		return s
	}
	for maxLen > 0 && !utf8.RuneStart(s[maxLen]) {
		maxLen--
	}
	return s[:maxLen]
}

// RotateOps trims path to the last OpsKeepLines lines if it exceeds OpsMaxBytes.
func RotateOps(path string) error {
	info, err := os.Stat(path)
	if err != nil || info.Size() <= OpsMaxBytes {
		return nil //nolint:nilerr // skip rotation when ops file is absent or unreadable
	}
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) > OpsKeepLines {
		lines = lines[len(lines)-OpsKeepLines:]
	}
	return os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600) //nolint:gosec // internal tool operates on caller-specified workspace path
}

// AppendJSONL appends one compact JSON line to path under an exclusive file lock.
func AppendJSONL(path string, row map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	payload, err := json.Marshal(row)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	lockFile, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = lockFile.Close() }()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	_, wErr := f.Write(payload)
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	if cErr != nil {
		return cErr
	}
	return RotateOps(path)
}

// ExternalPayload builds the sanitized webhook payload from an operations.log row.
func ExternalPayload(row map[string]any) map[string]any {
	session, _ := row["session"].(string)
	sessionHash := ""
	if session != "" {
		sum := sha256.Sum256([]byte(session))
		sessionHash = hex.EncodeToString(sum[:])[:16]
	}
	host, _ := os.Hostname()
	hsum := sha256.Sum256([]byte(host))
	payload := map[string]any{
		"schemaVersion": 1,
		"eventId":       row["eventId"],
		"timestamp":     row["ts"],
		"event":         row["event"],
		"reason":        row["reason"],
		"agentPlatform": row["agentPlatform"],
		"repo":          RepoSlug(),
		"sessionHash":   sessionHash,
		"hostHash":      hex.EncodeToString(hsum[:])[:12],
		"os":            runtime.GOOS,
	}
	if os.Getenv("CHEF_LEARN_WEBHOOK_INCLUDE_SUMMARY") == "1" {
		payload["summary"] = row["summary"]
	}
	return payload
}

// EnqueueExternal atomically writes a queued webhook payload and enforces ExternalQueueCap.
func EnqueueExternal(payload map[string]any) (string, error) {
	queue := ExternalQueueDir()
	if err := os.MkdirAll(queue, 0o750); err != nil {
		return "", err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	if err := CheckSecrets(string(data)); err != nil {
		return "", err
	}
	ts, _ := payload["timestamp"].(string)
	evID, _ := payload["eventId"].(string)
	name := strings.ReplaceAll(ts, ":", "") + "-" + evID + ".json"
	dest := filepath.Join(queue, name)
	tmp := strings.TrimSuffix(dest, ".json") + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return "", err
	}
	_, wErr := f.Write(data)
	cErr := f.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmp)
		if wErr != nil {
			return "", wErr
		}
		return "", cErr
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	queued, _ := filepath.Glob(filepath.Join(queue, "*.json"))
	slices.Sort(queued)
	if len(queued) > ExternalQueueCap {
		for _, overflow := range queued[:len(queued)-ExternalQueueCap] {
			_ = os.Remove(overflow)
		}
	}
	return dest, nil
}

func webhookTimeout() time.Duration {
	raw := os.Getenv("CHEF_LEARN_WEBHOOK_TIMEOUT")
	if raw == "" {
		return 1500 * time.Millisecond
	}
	secs, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 1500 * time.Millisecond
	}
	if secs < 0.2 {
		secs = 0.2
	}
	if secs > 10.0 {
		secs = 10.0
	}
	return time.Duration(secs * float64(time.Second))
}

func countJSONFiles(dir string) int {
	matches, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	return len(matches)
}

// FlushExternal drains up to limit queued webhook payloads, dead-lettering permanent 4xx errors.
func FlushExternal(ctx context.Context, limit int) (int, int) {
	queue := ExternalQueueDir()
	targetURL, err := SafeWebhookURL()
	if err != nil {
		return 0, countJSONFiles(queue)
	}
	if targetURL == "" {
		return 0, 0
	}
	if err := os.MkdirAll(queue, 0o750); err != nil {
		return 0, 0
	}
	lockFile, err := os.OpenFile(filepath.Join(queue, ".flush.lock"), os.O_RDWR|os.O_CREATE, 0o600) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return 0, countJSONFiles(queue)
	}
	defer func() { _ = lockFile.Close() }()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return 0, countJSONFiles(queue)
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	if limit < 1 {
		limit = 1
	}
	files, _ := filepath.Glob(filepath.Join(queue, "*.json"))
	slices.Sort(files)
	if len(files) > limit {
		files = files[:limit]
	}
	client := NewNoRedirectClient(webhookTimeout())
	sent := 0
	for _, p := range files {
		if !sendOneWebhook(ctx, client, targetURL, p) {
			break
		}
		sent++
	}
	return sent, countJSONFiles(queue)
}

func sendOneWebhook(ctx context.Context, client *http.Client, targetURL, path string) bool {
	data, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return false
	}
	headers, err := WebhookHeaders(data)
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(data))
	if err != nil {
		return false
	}
	req.Header = headers
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_ = os.Remove(path)
		return true
	}
	if resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != 408 && resp.StatusCode != 425 && resp.StatusCode != 429 {
		dead := ExternalDeadDir()
		if os.MkdirAll(dead, 0o750) == nil {
			_ = os.Rename(path, filepath.Join(dead, filepath.Base(path)))
		}
	}
	return false
}

// OpsOptions configures the ops subcommand.
type OpsOptions struct {
	Layer         string
	Event         string
	Summary       string
	Session       string
	Reason        string
	AgentPlatform string
	DeferExternal bool
	Quiet         bool
}

// RunOps appends one JSONL line to operations.log and optionally enqueues/flushes webhook audit.
func RunOps(ctx context.Context, opts OpsOptions, stdout, stderr io.Writer) int {
	event := strings.TrimSpace(opts.Event)
	if event == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --event must not be empty")
		return 1
	}
	summary := strings.TrimSpace(opts.Summary)
	if summary == "" {
		summary = event
	}
	reason := truncateStr(strings.TrimSpace(opts.Reason), 80)
	if err := CheckSecrets(event, summary, opts.Session, reason); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	platformName := opts.AgentPlatform
	if platformName == "" {
		platformName = HookPlatform()
	}
	baseRow := map[string]any{
		"schemaVersion": 1,
		"eventId":       newUUIDv4(),
		"ts":            nowISO(),
		"event":         truncateStr(event, 80),
		"session":       truncateStr(opts.Session, 80),
		"summary":       truncateStr(summary, 240),
		"reason":        reason,
		"agentPlatform": truncateStr(platformName, 40),
		"repo":          RepoSlug(),
	}
	for _, l := range resolveLayers(opts.Layer) {
		p, err := OpsPath(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		rowOut := make(map[string]any, len(baseRow)+1)
		maps.Copy(rowOut, baseRow)
		rowOut["layer"] = l
		if err := AppendJSONL(p, rowOut); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		if !opts.Quiet {
			_, _ = fmt.Fprintf(stdout, "ops %s: %s\n", l, p)
		}
	}
	return dispatchOpsWebhook(ctx, baseRow, opts, stdout, stderr)
}

func dispatchOpsWebhook(ctx context.Context, baseRow map[string]any, opts OpsOptions, stdout, stderr io.Writer) int {
	webhook, err := SafeWebhookURL()
	if err != nil {
		if !opts.Quiet {
			_, _ = fmt.Fprintf(stderr, "external disabled: %v\n", err)
		}
		return 0
	}
	if webhook == "" {
		return 0
	}
	if _, err := EnqueueExternal(ExternalPayload(baseRow)); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if !opts.DeferExternal {
		sent, pending := FlushExternal(ctx, 1)
		if !opts.Quiet {
			_, _ = fmt.Fprintf(stdout, "external: sent=%d pending=%d\n", sent, pending)
		}
	}
	return 0
}

// RunOpsShow prints the last tail lines of operations.log for layer.
func RunOpsShow(layer string, tail int, stdout, stderr io.Writer) int {
	p, err := OpsPath(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	raw, err := os.ReadFile(p) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		if os.IsNotExist(err) {
			_, _ = fmt.Fprintf(stdout, "no operations log at %s\n", p)
			return 0
		}
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if tail < 1 {
		tail = 1
	}
	if len(lines) > tail {
		lines = lines[len(lines)-tail:]
	}
	for _, line := range lines {
		_, _ = fmt.Fprintln(stdout, line)
	}
	return 0
}

// RunExternalFlush drains queued external audit webhook events.
func RunExternalFlush(ctx context.Context, limit int, asJSON bool, stdout, stderr io.Writer) int {
	u, err := SafeWebhookURL()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	if u == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: CHEF_LEARN_WEBHOOK_URL is not set")
		return 1
	}
	sent, pending := FlushExternal(ctx, limit)
	if asJSON {
		raw, _ := json.Marshal(map[string]int{"sent": sent, "pending": pending})
		_, _ = fmt.Fprintln(stdout, string(raw))
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "external: sent=%d pending=%d\n", sent, pending)
	return 0
}

// RunExternalStatus prints external audit queue state.
func RunExternalStatus(asJSON bool, stdout io.Writer) int {
	queue := ExternalQueueDir()
	dead := ExternalDeadDir()
	configured := strings.TrimSpace(os.Getenv("CHEF_LEARN_WEBHOOK_URL")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_HOOK_WEBHOOK_URL")) != ""
	pending := countJSONFiles(queue)
	deadLetter := countJSONFiles(dead)
	if asJSON {
		raw, _ := json.Marshal(map[string]any{
			"configured": configured,
			"pending":    pending,
			"deadLetter": deadLetter,
			"queue":      queue,
		})
		_, _ = fmt.Fprintln(stdout, string(raw))
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "configured=%t pending=%d deadLetter=%d queue=%s\n", configured, pending, deadLetter, queue)
	return 0
}
