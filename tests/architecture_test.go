package tests

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/url"
	"os"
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

func outboundClients(path string, file *ast.File) []string {
	if strings.HasSuffix(path, "/internal/httpclient/transport.go") {
		return nil
	}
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

func TestNoRedistestInProduction(t *testing.T) {
	auditGo(t, []string{"cmd", "internal"}, noRedistestImports)
	assertFixture(t, "redistest-valid", "../internal/nodeapi/service.go", noRedistestImports)
	assertFixture(t, "redistest-invalid", "../internal/nodeapi/service.go", noRedistestImports,
		"production code must not import test harness: github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest")
}

func noRedistestImports(_ string, file *ast.File) []string {
	var findings []string
	for _, item := range file.Imports {
		name, err := strconv.Unquote(item.Path.Value)
		if err != nil {
			continue
		}
		if strings.HasSuffix(name, "/internal/redisstore/redistest") || strings.Contains(name, "/internal/redisstore/redistest/") {
			findings = append(findings, "production code must not import test harness: "+name)
		}
	}
	return findings
}
