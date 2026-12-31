package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseSpecAndRender(t *testing.T) {
	raw := []byte(`openapi: 3.1.0
info:
  title: Test
  version: "1.2.3"
# comment line
paths:
  /v1/items:
    get:
      operationId: listItems
    post:
      operationId: createItem
    parameters:
      - name: ignored
components:
  schemas: {}
`)
	ver, ops, err := parseSpec("test-v1.yaml", raw)
	if err != nil {
		t.Fatalf("parseSpec: %v", err)
	}
	if ver != "1.2.3" {
		t.Fatalf("version = %q, want 1.2.3", ver)
	}
	if len(ops) != 2 || ops[0].OperationID != "listItems" || ops[1].Method != "POST" {
		t.Fatalf("unexpected ops: %+v", ops)
	}
	if isHTTPMethod("parameters") {
		t.Fatal("expected parameters not to be an HTTP method")
	}

	out := string(renderGeneratedIndexTS(
		[]contractDoc{{Name: "test-v1.yaml", Version: ver, SHA256: "abc", Operations: 2}},
		append(ops, operation{Contract: "test-v1.yaml", Method: "GET", Path: "/skip"}),
	))
	if !strings.Contains(out, `"test-v1.yaml": "abc"`) || !strings.Contains(out, `listItems: "/v1/items"`) {
		t.Fatalf("unexpected generated TS:\n%s", out)
	}
	if strings.Contains(out, "/skip") {
		t.Fatalf("expected operation without OperationID to be skipped:\n%s", out)
	}
	planeOut := string(renderPlaneTS("TEST_OPERATIONS", "TestOperations", "createTestOperations", []operation{
		{Contract: "test-v1.yaml", Method: "POST", Path: "/v1/items/{id}", OperationID: "UpdateItem", PathParams: []string{"id"}, IsWrite: true},
	}))
	if !strings.Contains(planeOut, "updateItem<T = Record<string, unknown>>(params: { id: string }, options?: OrchestraWriteOptions)") {
		t.Fatalf("unexpected plane TS:\n%s", planeOut)
	}
}

func TestWriteOrCheck(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "sub", "out.ts")
	content := []byte("export const x = 1;\n")

	if err := writeOrCheck(target, content, true); err == nil {
		t.Fatal("expected missing file error in check mode")
	}
	if err := writeOrCheck(target, content, false); err != nil {
		t.Fatalf("writeOrCheck write: %v", err)
	}
	if err := writeOrCheck(target, content, true); err != nil {
		t.Fatalf("writeOrCheck check match: %v", err)
	}
	if err := writeOrCheck(target, []byte("different"), true); err == nil {
		t.Fatal("expected drift error in check mode")
	}
}

func TestRunCheckAgainstRepo(t *testing.T) {
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", "..", ".."))
	t.Chdir(repoRoot)
	if err := run(true); err != nil {
		t.Fatalf("run(true): %v", err)
	}

	tmp := t.TempDir()
	t.Chdir(tmp)
	if err := run(true); err == nil {
		t.Fatal("expected error when specs are missing")
	}
}
