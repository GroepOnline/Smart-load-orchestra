package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

type scan func(string, *ast.File) []string

func auditGo(t *testing.T, dirs []string, check scan) {
	t.Helper()
	for _, dir := range dirs {
		err := filepath.WalkDir(filepath.Join("..", dir), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
			if err != nil {
				return err
			}
			if ast.IsGenerated(file) {
				return nil
			}
			for _, finding := range check(filepath.ToSlash(path), file) {
				t.Errorf("%s: %s", path, finding)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func assertFixture(t *testing.T, file, path string, check scan, want ...string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", file+".go.txt"))
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := parser.ParseFile(token.NewFileSet(), file, data, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	if found := check(path, parsed); !slices.Equal(found, want) {
		t.Errorf("%s: violations %v, want %v", file, found, want)
	}
}

func TestZeroHardcodeCompliance(t *testing.T) {
	auditGo(t, []string{"cmd", "internal"}, zeroHardcode)
	const attribution = "Class A constants require an adapter path and valid source/checked attribution"
	assertFixture(t, "hardcode-valid", "../internal/storage/adapter.go", zeroHardcode)
	assertFixture(t, "hardcode-valid", "../internal/domain/adapter.go", zeroHardcode, attribution)
	assertFixture(t, "hardcode-invalid", "../internal/storage/adapter.go", zeroHardcode, attribution, attribution, "policy initialized in code: failoverBudget", attribution, "forbidden token prefix or product endpoint literal")
}

var (
	policyName    = regexp.MustCompile(`(?i)(failoverbudget|acceptttl|leasettl|heartbeatinterval|reaperinterval|selffencemargin|jwtmaxttl|runnerimagemaxage|bursthold|burstcooldown|offlinebuffer|partsizebytes|provid(er)?limit|provider(endpoint|url)|vend(o?r)?limit)`)
	providerValue = regexp.MustCompile(`(?i)(cloudflare\.com|amazonaws\.com|backblazeb2\.com|githubusercontent\.com)`)
	sourceTag     = regexp.MustCompile(`\bsource:\s*(\S+)`)
	checkedTag    = regexp.MustCompile(`\bchecked:\s*(\d{4}-\d{2}-\d{2})\b`)
)

func zeroHardcode(path string, file *ast.File) []string {
	var findings []string
	ast.Inspect(file, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.BasicLit:
			if n.Kind != token.STRING {
				break
			}
			value, err := strconv.Unquote(n.Value)
			if err == nil && (strings.Contains(value, "cgat_") || providerValue.MatchString(value)) {
				findings = append(findings, "forbidden token prefix or product endpoint literal")
			}
		case *ast.GenDecl:
			if n.Tok != token.CONST && n.Tok != token.VAR {
				break
			}
			for _, spec := range n.Specs {
				value := spec.(*ast.ValueSpec)
				doc := strings.Join([]string{n.Doc.Text(), value.Doc.Text(), value.Comment.Text()}, "\n")
				classA := strings.Contains(strings.ToLower(doc), "class a") || sourceTag.MatchString(doc) || checkedTag.MatchString(doc) || (n.Tok == token.CONST && classAPath(path))
				if classA {
					if !classAPath(path) || !attributed(doc) || n.Tok != token.CONST {
						findings = append(findings, "Class A constants require an adapter path and valid source/checked attribution")
					}
				}
				for _, name := range value.Names {
					if policyName.MatchString(strings.ReplaceAll(name.Name, "_", "")) &&
						(n.Tok == token.CONST || literalInitializer(value.Values)) {
						findings = append(findings, fmt.Sprintf("policy initialized in code: %s", name.Name))
					}
				}
			}
		}
		return true
	})
	return findings
}

func classAPath(path string) bool {
	for _, pkg := range []string{"runtime", "github", "storage", "webhook"} {
		if strings.Contains(path, "/internal/"+pkg+"/") {
			return true
		}
	}
	return false
}

func attributed(doc string) bool {
	source, checked := sourceTag.FindStringSubmatch(doc), checkedTag.FindStringSubmatch(doc)
	if len(source) != 2 || len(checked) != 2 {
		return false
	}
	link, err := url.Parse(source[1])
	if err != nil || link.Host == "" || (link.Scheme != "https" && link.Scheme != "http") {
		return false
	}
	_, err = time.Parse(time.DateOnly, checked[1])
	return err == nil
}

func literalInitializer(values []ast.Expr) bool {
	for _, expr := range values {
		found := false
		ast.Inspect(expr, func(n ast.Node) bool {
			if _, ok := n.(*ast.BasicLit); ok {
				found = true
			}
			return !found
		})
		if found {
			return true
		}
	}
	return false
}

func TestNoopOnlyInterfaces(t *testing.T) {
	auditGo(t, []string{"internal/domain"}, domainPorts)
	assertFixture(t, "port-valid", "../internal/domain/port.go", domainPorts)
	assertFixture(t, "port-invalid", "../internal/domain/port.go", domainPorts,
		"domain ports must not depend on an adapter: github.com/redis/go-redis/v9",
		"empty interface is not a domain port: Clock", "noop adapter belongs outside domain: NoopClock")
}

func domainPorts(_ string, file *ast.File) []string {
	var findings []string
	for _, i := range file.Imports {
		name, err := strconv.Unquote(i.Path.Value)
		if err != nil || strings.Contains(strings.Split(name, "/")[0], ".") || name == "net/http" {
			findings = append(findings, "domain ports must not depend on an adapter: "+name)
		}
	}
	for _, declaration := range file.Decls {
		switch d := declaration.(type) {
		case *ast.FuncDecl:
			if d.Recv != nil && (strings.HasPrefix(d.Name.Name, "Noop") || strings.HasPrefix(d.Name.Name, "Nop")) {
				findings = append(findings, "noop adapter implementation belongs outside domain")
			}
		case *ast.GenDecl:
			if d.Tok != token.TYPE {
				continue
			}
			for _, spec := range d.Specs {
				s := spec.(*ast.TypeSpec)
				if port, ok := s.Type.(*ast.InterfaceType); ok && len(port.Methods.List) == 0 {
					findings = append(findings, "empty interface is not a domain port: "+s.Name.Name)
				}
				if strings.HasPrefix(s.Name.Name, "Noop") || strings.HasPrefix(s.Name.Name, "Nop") {
					if _, ok := s.Type.(*ast.InterfaceType); !ok {
						findings = append(findings, "noop adapter belongs outside domain: "+s.Name.Name)
					}
				}
			}
		}
	}
	return findings
}

func TestUserAgentEnforcement(t *testing.T) {
	auditGo(t, []string{"cmd", "internal"}, outboundClients)
	assertFixture(t, "user-agent-valid", "../internal/github/client.go", outboundClients)
	assertFixture(t, "user-agent-invalid", "../internal/github/client.go", outboundClients,
		"outbound HTTP must use the User-Agent transport: Client")
}

func outboundClients(_ string, file *ast.File) []string {
	imports := map[string]string{}
	for _, item := range file.Imports {
		name, err := strconv.Unquote(item.Path.Value)
		if err != nil || (name != "net/http" && name != "github.com/coder/websocket") {
			continue
		}
		parts := strings.Split(name, "/")
		alias := parts[len(parts)-1]
		if item.Name != nil {
			alias = item.Name.Name
		}
		imports[alias] = name
	}
	var findings []string
	if _, dot := imports["."]; dot {
		findings = append(findings, "dot import makes outbound transport enforcement ambiguous")
	}
	ast.Inspect(file, func(node ast.Node) bool {
		sel, ok := node.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		pkg, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		switch imports[pkg.Name] {
		case "net/http":
			switch sel.Sel.Name {
			case "Client", "Transport", "DefaultClient", "DefaultTransport", "Get", "Post", "PostForm", "Head", "RoundTripper":
				findings = append(findings, "outbound HTTP must use the User-Agent transport: "+sel.Sel.Name)
			}
		case "github.com/coder/websocket":
			if sel.Sel.Name == "Dial" {
				findings = append(findings, "outbound WebSocket must use the User-Agent transport")
			}
		}
		return true
	})
	return findings
}

type cmdPackageBudget struct {
	maxFiles int
	maxLines int
}

const (
	defaultCmdMaxFiles = 2
	defaultCmdMaxLines = 500
)

// cmdPackageBaselines freezes legacy heavy binaries so no new production Go
// files or lines are added to package main. Every cmd/* binary now satisfies
// the default thin-entrypoint cap (2 production files and 500 lines), so this
// map stays empty.
var cmdPackageBaselines = map[string]cmdPackageBudget{}

func TestCmdPackageRatchet(t *testing.T) {
	findings, err := auditCmdPackages(filepath.Join("..", "cmd"), cmdPackageBaselines)
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range findings {
		t.Error(finding)
	}

	assertCmdRatchetFixture(t, "thin-binary-valid", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-new/main.go", repeatGoLines("main", 10))
		writeRatchetFile(t, cmdRoot, "chef-new/main_test.go", repeatGoLines("main", 600))
		writeRatchetFile(t, cmdRoot, "chef-new/types.gen.go", repeatGoLines("main", 600))
		writeRatchetFile(t, cmdRoot, "chef-new/wire_gen.go", repeatGoLines("main", 600))
		writeRatchetFile(t, cmdRoot, "chef-new/generated.go", "// Code generated by fixture; DO NOT EDIT.\n"+repeatGoLines("main", 600))
	}, nil)

	assertCmdRatchetFixture(t, "thin-binary-too-many-files", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-new/main.go", repeatGoLines("main", 5))
		writeRatchetFile(t, cmdRoot, "chef-new/flags.go", repeatGoLines("main", 5))
		writeRatchetFile(t, cmdRoot, "chef-new/engine.go", repeatGoLines("main", 5))
	}, nil,
		"cmd/chef-new: 3 production Go files exceeds default cap of 2; move reusable logic under internal/",
	)

	assertCmdRatchetFixture(t, "thin-binary-too-many-lines", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-new/main.go", repeatGoLines("main", 505))
	}, nil,
		"cmd/chef-new: 505 production Go lines exceeds default cap of 500; move reusable logic under internal/",
	)

	legacyBaselines := map[string]cmdPackageBudget{
		"chef-legacy": {maxFiles: 3, maxLines: 600},
	}
	assertCmdRatchetFixture(t, "legacy-within-baseline", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/a.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/b.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/c.go", repeatGoLines("main", 200))
	}, legacyBaselines)

	assertCmdRatchetFixture(t, "legacy-exceeds-baseline", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/a.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/b.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/c.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/d.go", repeatGoLines("main", 10))
	}, legacyBaselines,
		"cmd/chef-legacy: 4 production Go files exceeds ratchet ceiling of 3; move reusable logic under internal/",
		"cmd/chef-legacy: 610 production Go lines exceeds ratchet ceiling of 600; move reusable logic under internal/",
	)

	assertCmdRatchetFixture(t, "legacy-loose-files-baseline", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/a.go", repeatGoLines("main", 300))
		writeRatchetFile(t, cmdRoot, "chef-legacy/b.go", repeatGoLines("main", 300))
	}, legacyBaselines,
		"cmd/chef-legacy: 2 production Go files is below ratchet ceiling of 3; lower maxFiles to 2 in cmdPackageBaselines",
	)

	assertCmdRatchetFixture(t, "legacy-loose-lines-baseline", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/a.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/b.go", repeatGoLines("main", 200))
		writeRatchetFile(t, cmdRoot, "chef-legacy/c.go", repeatGoLines("main", 150))
	}, legacyBaselines,
		"cmd/chef-legacy: 550 production Go lines is below ratchet ceiling of 600; lower maxLines to 550 in cmdPackageBaselines",
	)

	assertCmdRatchetFixture(t, "legacy-loose-both-baseline", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/a.go", repeatGoLines("main", 260))
		writeRatchetFile(t, cmdRoot, "chef-legacy/b.go", repeatGoLines("main", 260))
	}, legacyBaselines,
		"cmd/chef-legacy: 2 production Go files is below ratchet ceiling of 3; lower maxFiles to 2 in cmdPackageBaselines",
		"cmd/chef-legacy: 520 production Go lines is below ratchet ceiling of 600; lower maxLines to 520 in cmdPackageBaselines",
	)

	assertCmdRatchetFixture(t, "stale-baseline-entries", func(cmdRoot string) {
		writeRatchetFile(t, cmdRoot, "chef-legacy/main.go", repeatGoLines("main", 100))
	}, map[string]cmdPackageBudget{
		"chef-legacy":  {maxFiles: 3, maxLines: 600},
		"chef-removed": {maxFiles: 5, maxLines: 900},
	},
		"cmd/chef-legacy: within default cap (1 files <= 2, 100 lines <= 500); remove entry from cmdPackageBaselines",
		"cmd/chef-removed: stale ratchet baseline entry (directory missing); remove entry from cmdPackageBaselines",
	)
}

func TestInternalPackageRatchet(t *testing.T) {
	maxFiles, maxLines, baselines := loadInternalPackageBaseline(t, filepath.Join("..", "tools", "check-file-budgets", "baseline.json"))
	findings, err := auditInternalPackages(filepath.Join("..", "internal"), baselines, maxFiles, maxLines)
	if err != nil {
		t.Fatal(err)
	}
	for _, finding := range findings {
		t.Error(finding)
	}

	assertInternalRatchetFixture(t, "internal-package-valid", func(root string) {
		writeRatchetFile(t, root, "alpha/a.go", repeatGoLines("alpha", 120))
		writeRatchetFile(t, root, "alpha/b.go", repeatGoLines("alpha", 120))
		writeRatchetFile(t, root, "alpha/a_test.go", repeatGoLines("alpha", 700))
		writeRatchetFile(t, root, "alpha/types.gen.go", repeatGoLines("alpha", 700))
		writeRatchetFile(t, root, "alpha/wire_gen.go", repeatGoLines("alpha", 700))
		writeRatchetFile(t, root, "alpha/generated.go", "// Code generated by fixture; DO NOT EDIT.\n"+repeatGoLines("alpha", 700))
		// Child subpackages are counted independently from their parent package.
		writeRatchetFile(t, root, "alpha/sub/s.go", repeatGoLines("sub", 200))
	}, nil, 2, 300)

	assertInternalRatchetFixture(t, "internal-package-exceeds-default-cap", func(root string) {
		writeRatchetFile(t, root, "alpha/a.go", repeatGoLines("alpha", 120))
		writeRatchetFile(t, root, "alpha/b.go", repeatGoLines("alpha", 120))
		writeRatchetFile(t, root, "alpha/c.go", repeatGoLines("alpha", 120))
	}, nil, 2, 300,
		"internal/alpha: 3 production Go files exceeds default cap of 2; extract focused subpackages",
		"internal/alpha: 360 production Go lines exceeds default cap of 300; extract focused subpackages",
	)

	legacyBaselines := map[string]internalPackageBudget{
		"internal/legacy": {Files: 3, Lines: 360},
	}
	assertInternalRatchetFixture(t, "internal-legacy-within-baseline", func(root string) {
		writeRatchetFile(t, root, "legacy/a.go", repeatGoLines("legacy", 120))
		writeRatchetFile(t, root, "legacy/b.go", repeatGoLines("legacy", 120))
		writeRatchetFile(t, root, "legacy/c.go", repeatGoLines("legacy", 120))
	}, legacyBaselines, 2, 300)

	assertInternalRatchetFixture(t, "internal-legacy-exceeds-baseline", func(root string) {
		writeRatchetFile(t, root, "legacy/a.go", repeatGoLines("legacy", 120))
		writeRatchetFile(t, root, "legacy/b.go", repeatGoLines("legacy", 120))
		writeRatchetFile(t, root, "legacy/c.go", repeatGoLines("legacy", 120))
		writeRatchetFile(t, root, "legacy/d.go", repeatGoLines("legacy", 10))
	}, legacyBaselines, 2, 300,
		"internal/legacy: 4 production Go files exceeds ratchet ceiling of 3; extract focused subpackages",
		"internal/legacy: 370 production Go lines exceeds ratchet ceiling of 360; extract focused subpackages",
	)

	assertInternalRatchetFixture(t, "internal-stale-and-loose-baselines", func(root string) {
		writeRatchetFile(t, root, "cleaned/a.go", repeatGoLines("cleaned", 100))
		writeRatchetFile(t, root, "shrunk/a.go", repeatGoLines("shrunk", 200))
		writeRatchetFile(t, root, "shrunk/b.go", repeatGoLines("shrunk", 150))
	}, map[string]internalPackageBudget{
		"internal/cleaned": {Files: 4, Lines: 500},
		"internal/shrunk":  {Files: 3, Lines: 400},
		"internal/removed": {Files: 5, Lines: 900},
	}, 2, 300,
		"internal/cleaned: within default cap (1 files <= 2, 100 lines <= 300); remove entry from tools/check-file-budgets/baseline.json",
		"internal/shrunk: 2 production Go files is below ratchet ceiling 3; lower files cap to 2 in tools/check-file-budgets/baseline.json",
		"internal/shrunk: 350 production Go lines is below ratchet ceiling 400; lower lines cap to 350 in tools/check-file-budgets/baseline.json",
		"internal/removed: stale ratchet baseline entry (package missing); remove entry from tools/check-file-budgets/baseline.json",
	)
}

func assertCmdRatchetFixture(t *testing.T, name string, setup func(cmdRoot string), baselines map[string]cmdPackageBudget, want ...string) {
	t.Helper()
	cmdRoot := t.TempDir()
	setup(cmdRoot)
	found, err := auditCmdPackages(cmdRoot, baselines)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !slices.Equal(found, want) {
		t.Errorf("%s: violations %v, want %v", name, found, want)
	}
}

func writeRatchetFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func repeatGoLines(pkg string, totalLines int) string {
	var b strings.Builder
	b.WriteString("package " + pkg + "\n")
	for i := 1; i < totalLines; i++ {
		b.WriteString("// line\n")
	}
	return b.String()
}

func auditCmdPackages(cmdRoot string, baselines map[string]cmdPackageBudget) ([]string, error) {
	entries, err := os.ReadDir(cmdRoot)
	if err != nil {
		return nil, err
	}
	var findings []string
	seen := map[string]bool{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		seen[name] = true
		files, lines, err := countCmdPackageProductionGo(filepath.Join(cmdRoot, name))
		if err != nil {
			return nil, err
		}
		findings = append(findings, checkCmdPackageBudget(name, files, lines, baselines)...)
	}
	baselineNames := make([]string, 0, len(baselines))
	for name := range baselines {
		baselineNames = append(baselineNames, name)
	}
	slices.Sort(baselineNames)
	for _, name := range baselineNames {
		if !seen[name] {
			findings = append(findings, fmt.Sprintf("cmd/%s: stale ratchet baseline entry (directory missing); remove entry from cmdPackageBaselines", name))
		}
	}
	return findings, nil
}

func countCmdPackageProductionGo(pkgDir string) (int, int, error) {
	files, lines := 0, 0
	err := filepath.WalkDir(pkgDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") ||
			strings.HasSuffix(path, "_test.go") ||
			strings.HasSuffix(path, ".gen.go") ||
			strings.HasSuffix(path, "_gen.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), path, raw, parser.ParseComments)
		if err != nil {
			return err
		}
		if ast.IsGenerated(parsed) {
			return nil
		}
		files++
		lines += countLinesBytes(raw)
		return nil
	})
	return files, lines, err
}

func countLinesBytes(data []byte) int {
	if len(data) == 0 {
		return 0
	}
	n := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		n++
	}
	return n
}

func checkCmdPackageBudget(name string, files, lines int, baselines map[string]cmdPackageBudget) []string {
	var findings []string
	ceiling, ratcheted := baselines[name]
	if !ratcheted {
		if files > defaultCmdMaxFiles {
			findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go files exceeds default cap of %d; move reusable logic under internal/", name, files, defaultCmdMaxFiles))
		}
		if lines > defaultCmdMaxLines {
			findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go lines exceeds default cap of %d; move reusable logic under internal/", name, lines, defaultCmdMaxLines))
		}
		return findings
	}
	if files <= defaultCmdMaxFiles && lines <= defaultCmdMaxLines {
		findings = append(findings, fmt.Sprintf("cmd/%s: within default cap (%d files <= %d, %d lines <= %d); remove entry from cmdPackageBaselines", name, files, defaultCmdMaxFiles, lines, defaultCmdMaxLines))
		return findings
	}
	if files > ceiling.maxFiles {
		findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go files exceeds ratchet ceiling of %d; move reusable logic under internal/", name, files, ceiling.maxFiles))
	} else if files < ceiling.maxFiles {
		findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go files is below ratchet ceiling of %d; lower maxFiles to %d in cmdPackageBaselines", name, files, ceiling.maxFiles, files))
	}
	if lines > ceiling.maxLines {
		findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go lines exceeds ratchet ceiling of %d; move reusable logic under internal/", name, lines, ceiling.maxLines))
	} else if lines < ceiling.maxLines {
		findings = append(findings, fmt.Sprintf("cmd/%s: %d production Go lines is below ratchet ceiling of %d; lower maxLines to %d in cmdPackageBaselines", name, lines, ceiling.maxLines, lines))
	}
	return findings
}

const repoModulePath = "github.com/GroepOnline/Smart-load-orchestra"

type layeringRule struct {
	name      string
	roots     []string
	forbidden []string
}

var packageLayeringRules = []layeringRule{
	{
		name: "edge-binaries",
		roots: []string{
			repoModulePath + "/cmd/chef-cli",
			repoModulePath + "/cmd/chef-runner",
			repoModulePath + "/cmd/chef-bridge",
			repoModulePath + "/internal/cliapp",
			repoModulePath + "/internal/runnerapp",
		},
		forbidden: []string{
			repoModulePath + "/internal/redisstore",
			repoModulePath + "/internal/authstore",
			repoModulePath + "/internal/bootstrap/valkey",
			"github.com/redis/go-redis/v9",
		},
	},
	{
		name: "cli-binary",
		roots: []string{
			repoModulePath + "/cmd/chef-cli",
			repoModulePath + "/internal/cliapp",
		},
		forbidden: []string{
			repoModulePath + "/internal/observability",
			"github.com/getsentry/sentry-go",
		},
	},
	{
		name:  "control-plane",
		roots: []string{repoModulePath + "/internal/httpapi/control"},
		forbidden: []string{
			repoModulePath + "/internal/runtime",
			repoModulePath + "/internal/storage",
			repoModulePath + "/internal/ilbsim",
			repoModulePath + "/internal/telemetryapi",
			"github.com/aws/aws-sdk-go-v2/aws/signer/v4",
		},
	},
	{
		name: "server-binary",
		roots: []string{
			repoModulePath + "/cmd/chef-server",
			repoModulePath + "/internal/serverapp",
		},
		forbidden: []string{
			repoModulePath + "/internal/runtime",
			repoModulePath + "/internal/ilbsim",
		},
	},
	{
		name:  "telemetry-plane",
		roots: []string{repoModulePath + "/internal/telemetryapi"},
		forbidden: []string{
			repoModulePath + "/internal/httpapi/control",
			repoModulePath + "/internal/control",
			repoModulePath + "/internal/runtime",
			repoModulePath + "/internal/ilbsim",
		},
	},
}

func TestPackageLayeringBoundaries(t *testing.T) {
	graph := loadTransitiveImportGraph(t, packageLayeringRules)
	for _, violation := range evaluateLayeringBoundaries(graph, packageLayeringRules) {
		t.Error(violation)
	}

	cleanGraph := map[string][]string{
		repoModulePath + "/cmd/chef-cli":             {repoModulePath + "/internal/cliapp"},
		repoModulePath + "/internal/cliapp":          {repoModulePath + "/internal/auth", repoModulePath + "/internal/bootstrap", repoModulePath + "/internal/insight"},
		repoModulePath + "/cmd/chef-runner":          {repoModulePath + "/internal/runnerapp"},
		repoModulePath + "/internal/runnerapp":       {repoModulePath + "/internal/auth", repoModulePath + "/internal/runtime"},
		repoModulePath + "/cmd/chef-bridge":          {repoModulePath + "/internal/auth"},
		repoModulePath + "/internal/auth":            {repoModulePath + "/internal/httpapi/problem"},
		repoModulePath + "/internal/bootstrap":       {},
		repoModulePath + "/internal/insight":         {repoModulePath + "/internal/redact"},
		repoModulePath + "/internal/httpapi/control": {repoModulePath + "/internal/httpapi/authz", repoModulePath + "/internal/httpapi/problem", repoModulePath + "/internal/control"},
		repoModulePath + "/cmd/chef-server":          {repoModulePath + "/internal/serverapp"},
		repoModulePath + "/internal/serverapp":       {repoModulePath + "/internal/httpapi/control", repoModulePath + "/internal/telemetryapi", repoModulePath + "/internal/authstore", repoModulePath + "/internal/storage"},
		repoModulePath + "/internal/telemetryapi":    {repoModulePath + "/internal/httpapi/authz", repoModulePath + "/internal/replayschema", repoModulePath + "/internal/redisstore"},
	}
	if got := evaluateLayeringBoundaries(cleanGraph, packageLayeringRules); len(got) != 0 {
		t.Errorf("clean synthetic graph reported unexpected violations: %v", got)
	}

	brokenGraph := map[string][]string{
		repoModulePath + "/cmd/chef-cli":             {repoModulePath + "/internal/cliapp"},
		repoModulePath + "/internal/cliapp":          {repoModulePath + "/internal/auth", repoModulePath + "/internal/bootstrap"},
		repoModulePath + "/cmd/chef-runner":          {repoModulePath + "/internal/runnerapp"},
		repoModulePath + "/internal/runnerapp":       {repoModulePath + "/internal/auth"},
		repoModulePath + "/cmd/chef-bridge":          {repoModulePath + "/internal/auth"},
		repoModulePath + "/internal/auth":            {repoModulePath + "/internal/redisstore", repoModulePath + "/internal/observability"},
		repoModulePath + "/internal/redisstore":      {"github.com/redis/go-redis/v9"},
		repoModulePath + "/internal/observability":   {"github.com/getsentry/sentry-go"},
		repoModulePath + "/internal/bootstrap":       {repoModulePath + "/internal/bootstrap/valkey"},
		repoModulePath + "/internal/httpapi/control": {repoModulePath + "/internal/runtime"},
		repoModulePath + "/internal/runtime":         {repoModulePath + "/internal/storage"},
		repoModulePath + "/internal/storage":         {"github.com/aws/aws-sdk-go-v2/aws/signer/v4"},
		repoModulePath + "/cmd/chef-server":          {repoModulePath + "/internal/serverapp"},
		repoModulePath + "/internal/serverapp":       {repoModulePath + "/internal/ilbsim"},
		repoModulePath + "/internal/telemetryapi":    {repoModulePath + "/internal/httpapi/control", repoModulePath + "/internal/ilbsim"},
	}
	violations := evaluateLayeringBoundaries(brokenGraph, packageLayeringRules)
	for _, wantSubstr := range []string{
		"edge-binaries: " + repoModulePath + "/cmd/chef-cli -> " + repoModulePath + "/internal/redisstore",
		"edge-binaries: " + repoModulePath + "/internal/cliapp -> " + repoModulePath + "/internal/redisstore",
		"edge-binaries: " + repoModulePath + "/internal/runnerapp -> " + repoModulePath + "/internal/redisstore",
		"edge-binaries: " + repoModulePath + "/cmd/chef-cli -> github.com/redis/go-redis/v9",
		"cli-binary: " + repoModulePath + "/cmd/chef-cli -> github.com/getsentry/sentry-go",
		"cli-binary: " + repoModulePath + "/internal/cliapp -> github.com/getsentry/sentry-go",
		"edge-binaries: " + repoModulePath + "/cmd/chef-cli -> " + repoModulePath + "/internal/bootstrap/valkey",
		"control-plane: " + repoModulePath + "/internal/httpapi/control -> " + repoModulePath + "/internal/runtime",
		"control-plane: " + repoModulePath + "/internal/httpapi/control -> github.com/aws/aws-sdk-go-v2/aws/signer/v4",
		"server-binary: " + repoModulePath + "/cmd/chef-server -> " + repoModulePath + "/internal/ilbsim",
		"server-binary: " + repoModulePath + "/internal/serverapp -> " + repoModulePath + "/internal/ilbsim",
		"telemetry-plane: " + repoModulePath + "/internal/telemetryapi -> " + repoModulePath + "/internal/httpapi/control",
		"telemetry-plane: " + repoModulePath + "/internal/telemetryapi -> " + repoModulePath + "/internal/ilbsim",
	} {
		if !slices.ContainsFunc(violations, func(v string) bool { return strings.Contains(v, wantSubstr) }) {
			t.Errorf("broken synthetic graph missing violation containing %q; got %v", wantSubstr, violations)
		}
	}
}

func loadTransitiveImportGraph(t *testing.T, rules []layeringRule) map[string][]string {
	t.Helper()
	args := []string{"list", "-json", "-deps"}
	for _, rule := range rules {
		for _, root := range rule.roots {
			args = append(args, "./"+strings.TrimPrefix(root, repoModulePath+"/"))
		}
	}
	cmd := exec.Command("go", args...)
	cmd.Dir = ".."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go %s failed: %v\n%s", strings.Join(args, " "), err, string(out))
	}
	graph := map[string][]string{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg struct {
			ImportPath string
			Imports    []string
		}
		if err := dec.Decode(&pkg); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}
		graph[pkg.ImportPath] = pkg.Imports
	}
	return graph
}

func evaluateLayeringBoundaries(graph map[string][]string, rules []layeringRule) []string {
	var findings []string
	for _, rule := range rules {
		for _, root := range rule.roots {
			paths := shortestImportPaths(graph, root)
			for _, banned := range rule.forbidden {
				if chain, ok := paths[banned]; ok {
					findings = append(findings, fmt.Sprintf("%s: %s -> %s (via %s)", rule.name, root, banned, strings.Join(chain, " -> ")))
				}
			}
		}
	}
	slices.Sort(findings)
	return findings
}

func shortestImportPaths(graph map[string][]string, root string) map[string][]string {
	visited := map[string][]string{root: {root}}
	queue := []string{root}
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		for _, next := range graph[curr] {
			if _, seen := visited[next]; seen {
				continue
			}
			chain := append(slices.Clone(visited[curr]), next)
			visited[next] = chain
			queue = append(queue, next)
		}
	}
	return visited
}
