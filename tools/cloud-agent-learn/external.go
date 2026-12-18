package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	opsMaxBytes        = 2_000_000
	opsKeepLines       = 1500
	externalQueueCap   = 1000
	externalFlushBatch = 20
)

func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func nowISO() string {
	return time.Now().UTC().Format("2006-01-02T15:04:05Z")
}

func appendJSONL(path string, row map[string]any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(row)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	lockFile, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = lockFile.Close() }()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, wErr := f.Write(data)
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	if cErr != nil {
		return cErr
	}
	rotateOps(path)
	return nil
}

func rotateOps(path string) {
	info, err := os.Stat(path)
	if err != nil || info.Size() <= opsMaxBytes {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) > opsKeepLines {
		lines = lines[len(lines)-opsKeepLines:]
	}
	_ = os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600)
}

func safeWebhookURL() (string, error) {
	raw := strings.TrimSpace(os.Getenv("CHEF_LEARN_WEBHOOK_URL"))
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("CHEF_HOOK_WEBHOOK_URL"))
	}
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid external webhook URL: %w", err)
	}
	host := u.Hostname()
	localhost := host == "127.0.0.1" || host == "localhost" || host == "::1"
	if u.Scheme == "http" && !localhost {
		return "", fmt.Errorf("external webhook must use https; http is only allowed for localhost")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("external webhook must use https; http is only allowed for localhost")
	}
	if u.Host == "" || u.User != nil {
		return "", fmt.Errorf("external webhook URL must have a host and no embedded credentials")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("external webhook URL must not contain a query or fragment")
	}
	return raw, nil
}

func sha256HexPrefix(s string, n int) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:n]
}

func externalPayload(row map[string]any) map[string]any {
	session, _ := row["session"].(string)
	sessionHash := ""
	if session != "" {
		sessionHash = sha256HexPrefix(session, 16)
	}
	hostname, _ := os.Hostname()
	payload := map[string]any{
		"schemaVersion": 1,
		"eventId":       row["eventId"],
		"timestamp":     row["ts"],
		"event":         row["event"],
		"reason":        row["reason"],
		"agentPlatform": row["agentPlatform"],
		"repo":          repoSlug(),
		"sessionHash":   sessionHash,
		"hostHash":      sha256HexPrefix(hostname, 12),
		"os":            runtime.GOOS,
	}
	if os.Getenv("CHEF_LEARN_WEBHOOK_INCLUDE_SUMMARY") == "1" {
		payload["summary"] = row["summary"]
	}
	return payload
}

func listQueueJSON(dir string) []string {
	matches, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil
	}
	sort.Strings(matches)
	return matches
}

func enqueueExternal(payload map[string]any) (string, error) {
	queue := externalQueueDir()
	if err := os.MkdirAll(queue, 0o755); err != nil {
		return "", err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	if err := checkSecrets(string(data)); err != nil {
		return "", err
	}
	ts := strings.ReplaceAll(fmt.Sprint(payload["timestamp"]), ":", "")
	dest := filepath.Join(queue, fmt.Sprintf("%s-%s.json", ts, payload["eventId"]))
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	queued := listQueueJSON(queue)
	if len(queued) > externalQueueCap {
		for _, overflow := range queued[:len(queued)-externalQueueCap] {
			_ = os.Remove(overflow)
		}
	}
	return dest, nil
}

func webhookHeaders(data []byte) (http.Header, error) {
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, err
	}
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("User-Agent", "chefgroep-continual-learn/1")
	h.Set("Idempotency-Key", fmt.Sprint(parsed["eventId"]))
	if token := os.Getenv("CHEF_LEARN_WEBHOOK_TOKEN"); token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	if key := os.Getenv("CHEF_LEARN_WEBHOOK_HMAC_KEY"); key != "" {
		mac := hmac.New(sha256.New, []byte(key))
		_, _ = mac.Write(data)
		h.Set("X-Chef-Learn-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	return h, nil
}

func flushExternal(limit int) (int, int) {
	webhookURL, err := safeWebhookURL()
	queue := externalQueueDir()
	if err != nil {
		return 0, len(listQueueJSON(queue))
	}
	if webhookURL == "" {
		return 0, 0
	}
	timeout := 1.5
	if raw := os.Getenv("CHEF_LEARN_WEBHOOK_TIMEOUT"); raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			if v < 0.2 {
				v = 0.2
			}
			if v > 10.0 {
				v = 10.0
			}
			timeout = v
		}
	}
	_ = os.MkdirAll(queue, 0o755)
	lockFile, err := os.OpenFile(filepath.Join(queue, ".flush.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return 0, len(listQueueJSON(queue))
	}
	defer func() { _ = lockFile.Close() }()
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return 0, len(listQueueJSON(queue))
	}
	defer func() { _ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN) }()

	client := &http.Client{
		Timeout: time.Duration(timeout * float64(time.Second)),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	if limit < 1 {
		limit = 1
	}
	sent := 0
	files := listQueueJSON(queue)
	if len(files) > limit {
		files = files[:limit]
	}
	for _, p := range files {
		if !sendQueuedEvent(client, webhookURL, p) {
			break
		}
		sent++
	}
	return sent, len(listQueueJSON(queue))
}

func sendQueuedEvent(client *http.Client, webhookURL, path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	headers, err := webhookHeaders(data)
	if err != nil {
		return false
	}
	req, err := http.NewRequest(http.MethodPost, webhookURL, bytes.NewReader(data))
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
	if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
		resp.StatusCode != 408 && resp.StatusCode != 425 && resp.StatusCode != 429 {
		dead := externalDeadDir()
		_ = os.MkdirAll(dead, 0o755)
		_ = os.Rename(path, filepath.Join(dead, filepath.Base(path)))
	}
	return false
}

type opsArgs struct {
	layer         string
	event         string
	summary       string
	session       string
	reason        string
	agentPlatform string
	deferExternal bool
	quiet         bool
}

func cmdOps(a opsArgs, stdout, stderr io.Writer) int {
	event := strings.TrimSpace(a.event)
	if event == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --event must not be empty")
		return 1
	}
	summary := strings.TrimSpace(a.summary)
	if summary == "" {
		summary = event
	}
	reason := truncateStr(strings.TrimSpace(a.reason), 80)
	if err := checkSecrets(event, summary, a.session, reason); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	platform := a.agentPlatform
	if platform == "" {
		platform = hookPlatform()
	}
	row := map[string]any{
		"schemaVersion": 1,
		"eventId":       newUUIDv4(),
		"ts":            nowISO(),
		"event":         truncateStr(event, 80),
		"session":       truncateStr(a.session, 80),
		"summary":       truncateStr(summary, 240),
		"reason":        reason,
		"agentPlatform": truncateStr(platform, 40),
		"repo":          repoSlug(),
	}
	layers := validLayers
	if a.layer != "all" {
		layers = []string{a.layer}
	}
	if code := writeOpsLayers(layers, row, a.quiet, stdout, stderr); code != 0 {
		return code
	}
	return dispatchOpsWebhook(row, a.deferExternal, a.quiet, stdout, stderr)
}

func writeOpsLayers(layers []string, row map[string]any, quiet bool, stdout, stderr io.Writer) int {
	for _, l := range layers {
		p, err := opsPath(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		rowOut := make(map[string]any, len(row)+1)
		for k, v := range row {
			rowOut[k] = v
		}
		rowOut["layer"] = l
		if err := appendJSONL(p, rowOut); err != nil {
			_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
			return 1
		}
		if !quiet {
			_, _ = fmt.Fprintf(stdout, "ops %s: %s\n", l, p)
		}
	}
	return 0
}

func dispatchOpsWebhook(row map[string]any, deferExternal, quiet bool, stdout, stderr io.Writer) int {
	webhook, err := safeWebhookURL()
	if err != nil {
		if !quiet {
			_, _ = fmt.Fprintf(stderr, "external disabled: %v\n", err)
		}
		return 0
	}
	if webhook == "" {
		return 0
	}
	if _, err := enqueueExternal(externalPayload(row)); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	if !deferExternal {
		sent, pending := flushExternal(1)
		if !quiet {
			_, _ = fmt.Fprintf(stdout, "external: sent=%d pending=%d\n", sent, pending)
		}
	}
	return 0
}

func cmdOpsShow(layer string, tail int, stdout, stderr io.Writer) int {
	p, err := opsPath(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			_, _ = fmt.Fprintf(stdout, "no operations log at %s\n", p)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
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

func cmdExternalFlush(limit int, asJSON bool, stdout, stderr io.Writer) int {
	webhookURL, err := safeWebhookURL()
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	if webhookURL == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: CHEF_LEARN_WEBHOOK_URL is not set")
		return 1
	}
	sent, pending := flushExternal(limit)
	if asJSON {
		b, _ := json.Marshal(map[string]int{"sent": sent, "pending": pending})
		_, _ = fmt.Fprintln(stdout, string(b))
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "external: sent=%d pending=%d\n", sent, pending)
	return 0
}

func cmdExternalStatus(asJSON bool, stdout io.Writer) int {
	queue := externalQueueDir()
	dead := externalDeadDir()
	configured := strings.TrimSpace(os.Getenv("CHEF_LEARN_WEBHOOK_URL")) != "" ||
		strings.TrimSpace(os.Getenv("CHEF_HOOK_WEBHOOK_URL")) != ""
	pending := len(listQueueJSON(queue))
	deadCount := len(listQueueJSON(dead))
	if asJSON {
		b, _ := json.Marshal(map[string]any{
			"configured": configured,
			"pending":    pending,
			"deadLetter": deadCount,
			"queue":      queue,
		})
		_, _ = fmt.Fprintln(stdout, string(b))
		return 0
	}
	_, _ = fmt.Fprintf(stdout, "configured=%v pending=%d deadLetter=%d queue=%s\n", configured, pending, deadCount, queue)
	return 0
}
