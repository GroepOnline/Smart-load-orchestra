package cloudchrome

import (
	"encoding/json"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var defaultChromeCandidates = []string{
	"/usr/bin/google-chrome-stable",
	"/usr/local/bin/google-chrome",
	"/usr/bin/google-chrome",
	"/usr/bin/chromium",
}

// Config configures the cloud-chrome CLI subcommands.
type Config struct {
	Profile       string
	DefaultChrome string
	ExportDir     string
	Wrapper       string
	EnvFile       string
	ChromeBin     string
	ProcRoot      string
	Now           func() time.Time
}

// ConfigFromEnv resolves Config from environment variables using standard defaults.
func ConfigFromEnv() Config {
	home := os.Getenv("HOME")
	profile := envOr("CHEF_CHROME_USER_DATA_DIR", filepath.Join(home, ".config", "chefgroep", "agent-browser-chrome"))
	defaultChrome := envOr("CHEF_CHROME_DEFAULT_DIR", filepath.Join(home, ".config", "google-chrome"))
	exportDir := os.Getenv("CHEF_CHROME_EXPORT_DIR")
	if exportDir == "" {
		if info, err := os.Stat("/opt/cursor/artifacts"); err == nil && info.IsDir() {
			exportDir = "/opt/cursor/artifacts"
		} else {
			exportDir = filepath.Join(home, ".local", "share", "chefgroep", "chrome-sessions")
		}
	}
	wrapper := envOr("CHEF_CHROME_WRAPPER", filepath.Join(home, ".local", "bin", "chef-chrome"))
	envFile := envOr("CHEF_CHROME_ENVFILE", "/tmp/chef-chrome.env")
	chromeBin := os.Getenv("CHEF_CHROME_BIN")
	if chromeBin == "" {
		chromeBin = findChromeBin(defaultChromeCandidates)
	}
	return Config{
		Profile:       profile,
		DefaultChrome: defaultChrome,
		ExportDir:     exportDir,
		Wrapper:       wrapper,
		EnvFile:       envFile,
		ChromeBin:     chromeBin,
		Now:           clock.Now,
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func findChromeBin(candidates []string) string {
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return c
		}
	}
	return ""
}

// Run executes a cloud-chrome subcommand and returns an exit code.
func Run(cfg Config, args []string, stdout, stderr io.Writer) int {
	if cfg.Now == nil {
		cfg.Now = clock.Now
	}
	if len(args) == 0 {
		printUsage(stdout)
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "init":
		return cmdInit(cfg, stderr)
	case "status":
		return cmdStatus(cfg, rest, stdout, stderr)
	case "locate":
		return cmdLocate(cfg, rest, stdout, stderr)
	case "export":
		return cmdExport(cfg, rest, stderr)
	case "import":
		return cmdImport(cfg, rest, stderr)
	case "wrapper":
		_, _ = fmt.Fprintln(stdout, cfg.Wrapper)
		return 0
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		logErr(stderr, fmt.Sprintf("unknown command: %s", cmd))
		return 1
	}
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage: cloud-agent-chrome.sh <init|status|locate|export|import|wrapper> [args]

  init                 create persistent profile dirs + PATH wrapper (never wipes)
  status [--json]      profile path, cookies present, size, running chrome
  locate [--json]      user-data-dir of running chrome processes (if any)
  export [--yes]       tar the ChefGroep profile (no Cache) to artifacts
  import <tarball> --yes
                       restore a previously exported session into the profile
  wrapper              print the wrapper path (created by init)

Env: CHEF_CHROME_USER_DATA_DIR CHEF_CHROME_EXPORT_DIR CHEF_CHROME_BIN
Cookies/logins never go in git. Do not use incognito when continuity matters.
`)
}

func logInfo(stderr io.Writer, msg string) {
	_, _ = fmt.Fprintf(stderr, "[cloud-chrome] %s\n", msg)
}

func logErr(stderr io.Writer, msg string) {
	_, _ = fmt.Fprintf(stderr, "[cloud-chrome] ERROR: %s\n", msg)
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func validateShellValue(name, val string) error {
	if strings.ContainsAny(val, "\x00\r\n") {
		return fmt.Errorf("invalid %s: contains control characters", name)
	}
	return nil
}

func cmdInit(cfg Config, stderr io.Writer) int {
	chromeTarget := cfg.ChromeBin
	if chromeTarget == "" {
		chromeTarget = "/usr/bin/google-chrome-stable"
	}
	if err := validateShellValue("profile", cfg.Profile); err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	if err := validateShellValue("chrome bin", chromeTarget); err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	for _, dir := range []string{
		filepath.Join(cfg.Profile, "Default"),
		cfg.DefaultChrome,
		filepath.Dir(cfg.Wrapper),
		cfg.ExportDir,
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			logErr(stderr, fmt.Sprintf("mkdir %s: %v", dir, err))
			return 1
		}
	}
	_ = os.Chmod(cfg.Profile, 0o700)       //nolint:gosec // directory requires owner execute bit
	_ = os.Chmod(cfg.DefaultChrome, 0o700) //nolint:gosec // directory requires owner execute bit
	_ = os.WriteFile(filepath.Join(cfg.Profile, "First Run"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(cfg.DefaultChrome, "First Run"), nil, 0o600)

	wrapperContent := fmt.Sprintf(`#!/usr/bin/env bash
# ChefGroep persistent Chrome wrapper. Do not launch incognito.
exec %s \
  --user-data-dir=%s \
  --disable-session-crashed-bubble \
  --restore-last-session \
  "$@"
`, shellQuote(chromeTarget), shellQuote(cfg.Profile))
	if err := os.WriteFile(cfg.Wrapper, []byte(wrapperContent), 0o700); err != nil { //nolint:gosec // executable wrapper script requires owner execute bit
		logErr(stderr, fmt.Sprintf("write wrapper: %v", err))
		return 1
	}

	envContent := fmt.Sprintf(`# Generated by cloud-agent-chrome.sh init — source this in agent shells.
export CHEF_CHROME_USER_DATA_DIR=%s
export CHEF_CHROME_BIN=%s
export PLAYWRIGHT_CHROMIUM_USER_DATA_DIR=%s
`, shellQuote(cfg.Profile), shellQuote(chromeTarget), shellQuote(cfg.Profile))
	if err := os.WriteFile(cfg.EnvFile, []byte(envContent), 0o600); err != nil {
		logErr(stderr, fmt.Sprintf("write envfile: %v", err))
		return 1
	}
	_ = os.Chmod(cfg.EnvFile, 0o600)

	chromeLabel := cfg.ChromeBin
	if chromeLabel == "" {
		chromeLabel = "MISSING (profile still ready)"
	}
	logInfo(stderr, fmt.Sprintf("profile=%s wrapper=%s chrome=%s", cfg.Profile, cfg.Wrapper, chromeLabel))
	return 0
}

type statusPayload struct {
	Profile       string `json:"profile"`
	DefaultChrome string `json:"defaultChrome"`
	Exists        bool   `json:"exists"`
	CookiesDB     bool   `json:"cookiesDb"`
	Bytes         int64  `json:"bytes"`
	Running       bool   `json:"running"`
	Wrapper       string `json:"wrapper"`
	ChromeBin     string `json:"chromeBin"`
	ExportDir     string `json:"exportDir"`
}

func cmdStatus(cfg Config, args []string, stdout, stderr io.Writer) int {
	asJSON := len(args) > 0 && args[0] == "--json"
	exists := isDir(cfg.Profile)
	cookies := isFile(filepath.Join(cfg.Profile, "Default", "Cookies")) ||
		isFile(filepath.Join(cfg.Profile, "Default", "Network", "Cookies"))
	var size int64
	if exists {
		size = dirSizeBestEffort(cfg.Profile)
	}
	running, err := ChromeRunningIn(cfg.ProcRoot, cfg.Profile)
	if err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	if asJSON {
		payload := statusPayload{
			Profile:       cfg.Profile,
			DefaultChrome: cfg.DefaultChrome,
			Exists:        exists,
			CookiesDB:     cookies,
			Bytes:         size,
			Running:       running,
			Wrapper:       cfg.Wrapper,
			ChromeBin:     cfg.ChromeBin,
			ExportDir:     cfg.ExportDir,
		}
		raw, _ := json.Marshal(payload)
		_, _ = fmt.Fprintln(stdout, string(raw))
		return 0
	}
	chromeLabel := cfg.ChromeBin
	if chromeLabel == "" {
		chromeLabel = "missing"
	}
	_, _ = fmt.Fprintf(stdout, "profile=%s exists=%d cookies=%d bytes=%d running=%d wrapper=%s chrome=%s export=%s\n",
		cfg.Profile, boolInt(exists), boolInt(cookies), size, boolInt(running), cfg.Wrapper, chromeLabel, cfg.ExportDir)
	return 0
}

func cmdLocate(cfg Config, args []string, stdout, stderr io.Writer) int {
	asJSON := len(args) > 0 && args[0] == "--json"
	dirs, err := ChromeDirs(cfg.ProcRoot)
	if err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	if asJSON {
		payload := struct {
			Running []string `json:"running"`
		}{Running: dirs}
		raw, _ := json.Marshal(payload)
		_, _ = fmt.Fprintln(stdout, string(raw))
		return 0
	}
	if len(dirs) == 0 {
		logInfo(stderr, "no running chrome user-data-dir found")
		return 0
	}
	for _, d := range dirs {
		_, _ = fmt.Fprintln(stdout, d)
	}
	return 0
}

func cmdExport(cfg Config, args []string, stderr io.Writer) int {
	yes := false
	for _, arg := range args {
		switch arg {
		case "--yes":
			yes = true
		case "--from-running":
			logErr(stderr, "--from-running is not supported: a live profile exports inconsistent cookies; close Chrome, then run 'cloud-agent-chrome.sh export --yes'")
			return 1
		default:
			logErr(stderr, fmt.Sprintf("unknown export flag: %s", arg))
			return 1
		}
	}
	if !yes {
		logErr(stderr, fmt.Sprintf("refusing to export without --yes (cookies are secrets; tarball goes to %s)", cfg.ExportDir))
		return 1
	}
	if !isDir(cfg.Profile) {
		logErr(stderr, fmt.Sprintf("profile does not exist: %s", cfg.Profile))
		return 1
	}
	running, err := ChromeRunningIn(cfg.ProcRoot, cfg.Profile)
	if err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	if running {
		logErr(stderr, fmt.Sprintf("chrome is using %s — close it (or export will be inconsistent). locate: cloud-agent-chrome.sh locate", cfg.Profile))
		return 1
	}
	stamp := cfg.Now().UTC().Format("20060102T150405Z")
	dest := filepath.Join(cfg.ExportDir, fmt.Sprintf("chrome-session-%s.tgz", stamp))
	bytesWritten, err := ExportProfile(cfg.Profile, dest)
	if err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	logInfo(stderr, fmt.Sprintf("exported %d bytes -> %s (cookies inside; do not commit, do not print contents)", bytesWritten, dest))
	return 0
}

func cmdImport(cfg Config, args []string, stderr io.Writer) int {
	var tarball string
	yes := false
	for _, arg := range args {
		switch {
		case arg == "--yes":
			yes = true
		case strings.HasPrefix(arg, "-"):
			logErr(stderr, fmt.Sprintf("unknown import flag: %s", arg))
			return 1
		default:
			tarball = arg
		}
	}
	if !yes {
		logErr(stderr, "refusing to import without --yes")
		return 1
	}
	if tarball == "" {
		logErr(stderr, "usage: import <tarball> --yes")
		return 1
	}
	if !isFile(tarball) {
		logErr(stderr, fmt.Sprintf("tarball not found: %s", tarball))
		return 1
	}
	running, err := ChromeRunningIn(cfg.ProcRoot, cfg.Profile)
	if err != nil {
		logErr(stderr, err.Error())
		return 1
	}
	if running {
		logErr(stderr, fmt.Sprintf("chrome is using %s — close it before import", cfg.Profile))
		return 1
	}
	if isGitPath(cfg.Profile) {
		logErr(stderr, "refusing to import into a git path")
		return 1
	}
	if err := ImportProfile(tarball, cfg.Profile); err != nil {
		logErr(stderr, fmt.Sprintf("refusing to import %s: %v", filepath.Base(tarball), err))
		return 1
	}
	logInfo(stderr, fmt.Sprintf("imported session into %s", cfg.Profile))
	return 0
}

func isGitPath(path string) bool {
	cleaned := filepath.ToSlash(filepath.Clean(path))
	return strings.HasSuffix(cleaned, ".git") || strings.Contains(cleaned, "/.git/")
}

func isDir(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func isFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func dirSizeBestEffort(root string) int64 {
	var total int64
	_ = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil //nolint:nilerr // best-effort directory size calculation ignores walk errors
		}
		if info, infoErr := d.Info(); infoErr == nil {
			total += info.Size()
		}
		return nil
	})
	return total
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}
