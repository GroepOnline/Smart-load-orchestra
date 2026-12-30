package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

type operation struct {
	Contract    string
	Method      string
	Path        string
	OperationID string
	PathParams  []string
	IsWrite     bool
}

type contractDoc struct {
	Name       string `json:"name"`
	Version    string `json:"version"`
	SHA256     string `json:"sha256"`
	Operations int    `json:"operations"`
}

type lockOp struct {
	OperationID string `json:"operationId"`
	Route       string `json:"route"`
	Contract    string `json:"contract"`
}

type contractLock struct {
	SchemaVersion              int           `json:"schemaVersion"`
	Documents                  []contractDoc `json:"documents"`
	UniqueDocumentedOperations int           `json:"uniqueDocumentedOperations"`
	SDKOperations              []lockOp      `json:"sdkOperations"`
}

type specParser struct {
	name        string
	version     string
	section     string
	currentPath string
	hasOp       bool
	ops         []operation
}

var pathParamPattern = regexp.MustCompile(`\{([^}]+)\}`)

func isHTTPMethod(s string) bool {
	switch s {
	case "get", "post", "put", "delete", "patch", "head", "options":
		return true
	default:
		return false
	}
}

func isWriteMethod(method string) bool {
	switch method {
	case "POST", "PUT", "DELETE", "PATCH":
		return true
	default:
		return false
	}
}

func extractPathParams(path string) []string {
	matches := pathParamPattern.FindAllStringSubmatch(path, -1)
	if len(matches) == 0 {
		return nil
	}
	params := make([]string, 0, len(matches))
	for _, m := range matches {
		if len(m) == 2 && !slices.Contains(params, m[1]) {
			params = append(params, m[1])
		}
	}
	return params
}

func (p *specParser) handleLine(line string) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return
	}
	indent := len(line) - len(strings.TrimLeft(line, " "))
	if indent == 0 {
		p.currentPath = ""
		p.hasOp = false
		p.section = strings.TrimSuffix(trimmed, ":")
		if !strings.HasSuffix(trimmed, ":") {
			p.section = ""
		}
		return
	}
	if p.section == "info" && indent == 2 {
		if after, ok := strings.CutPrefix(trimmed, "version:"); ok {
			p.version = strings.Trim(strings.TrimSpace(after), `"'`)
		}
		return
	}
	if p.section == "paths" {
		p.handlePathLine(indent, trimmed)
	}
}

func (p *specParser) handlePathLine(indent int, trimmed string) {
	switch indent {
	case 2:
		if strings.HasPrefix(trimmed, "/") && strings.HasSuffix(trimmed, ":") {
			p.currentPath = strings.TrimSuffix(trimmed, ":")
			p.hasOp = false
		}
	case 4:
		if p.currentPath != "" && strings.HasSuffix(trimmed, ":") {
			if method := strings.TrimSuffix(trimmed, ":"); isHTTPMethod(method) {
				upper := strings.ToUpper(method)
				p.ops = append(p.ops, operation{
					Contract:   p.name,
					Method:     upper,
					Path:       p.currentPath,
					PathParams: extractPathParams(p.currentPath),
					IsWrite:    isWriteMethod(upper),
				})
				p.hasOp = true
			}
		}
	case 6:
		if p.hasOp {
			if after, ok := strings.CutPrefix(trimmed, "operationId:"); ok {
				p.ops[len(p.ops)-1].OperationID = strings.Trim(strings.TrimSpace(after), `"'`)
			}
		}
	}
}

func parseSpec(name string, raw []byte) (string, []operation, error) {
	p := specParser{name: name}
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		p.handleLine(sc.Text())
	}
	if err := sc.Err(); err != nil {
		return "", nil, err
	}
	return p.version, p.ops, nil
}

func writeOrCheck(path string, content []byte, check bool) error {
	if check {
		existing, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			return fmt.Errorf("missing generated file %s: %w", path, err)
		}
		if !bytes.Equal(existing, content) {
			return fmt.Errorf("generated file %s is out of date; run: go run ./tools/cmd/gen-orchestra-ts-sdk", path)
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	return os.WriteFile(path, content, 0o600)
}

func sortOperations(ops []operation) {
	slices.SortFunc(ops, func(a, b operation) int {
		if c := strings.Compare(a.OperationID, b.OperationID); c != 0 {
			return c
		}
		return strings.Compare(a.Path, b.Path)
	})
}

func run(check bool) error {
	type planeSpec struct {
		file        string
		outFile     string
		constName   string
		ifaceName   string
		factoryName string
	}
	planes := []planeSpec{
		{"control-v1.yaml", "packages/orchestra-sdk/src/generated-control.ts", "CONTROL_OPERATIONS", "OrchestraControlOperations", "createControlOperations"},
		{"node-v1.yaml", "packages/orchestra-sdk/src/generated-node.ts", "NODE_OPERATIONS", "OrchestraNodeOperations", "createNodeOperations"},
		{"telemetry-v1.yaml", "packages/orchestra-sdk/src/generated-telemetry.ts", "TELEMETRY_OPERATIONS", "OrchestraTelemetryOperations", "createTelemetryOperations"},
	}

	docs := make([]contractDoc, 0, len(planes))
	var allOps []operation

	if err := writeOrCheck("packages/orchestra-sdk/src/generated-types.ts", renderGeneratedTypesTS(), check); err != nil {
		return err
	}

	for _, p := range planes {
		raw, err := os.ReadFile(filepath.Join("api", "openapi", p.file))
		if err != nil {
			return fmt.Errorf("read %s: %w", p.file, err)
		}
		sum := sha256.Sum256(raw)
		version, ops, err := parseSpec(p.file, raw)
		if err != nil {
			return fmt.Errorf("parse %s: %w", p.file, err)
		}
		sortOperations(ops)
		docs = append(docs, contractDoc{
			Name:       p.file,
			Version:    version,
			SHA256:     hex.EncodeToString(sum[:]),
			Operations: len(ops),
		})
		if err := writeOrCheck(p.outFile, renderPlaneTS(p.constName, p.ifaceName, p.factoryName, ops), check); err != nil {
			return err
		}
		allOps = append(allOps, ops...)
	}

	sortOperations(allOps)

	lockOps := make([]lockOp, 0, len(allOps))
	for _, op := range allOps {
		lockOps = append(lockOps, lockOp{
			OperationID: op.OperationID,
			Route:       op.Method + " " + op.Path,
			Contract:    op.Contract,
		})
	}

	lockJSON, err := json.MarshalIndent(contractLock{
		SchemaVersion:              2,
		Documents:                  docs,
		UniqueDocumentedOperations: len(allOps),
		SDKOperations:              lockOps,
	}, "", "  ")
	if err != nil {
		return err
	}
	lockJSON = append(lockJSON, '\n')

	if err := writeOrCheck("packages/orchestra-sdk/src/generated.ts", renderGeneratedIndexTS(docs, allOps), check); err != nil {
		return err
	}
	return writeOrCheck("packages/orchestra-sdk/contract-lock.json", lockJSON, check)
}

func main() {
	check := flag.Bool("check", false, "verify generated files match api/openapi/*-v1.yaml")
	flag.Parse()
	if err := run(*check); err != nil {
		fmt.Fprintf(os.Stderr, "gen-orchestra-ts-sdk: %v\n", err)
		os.Exit(1)
	}
}
