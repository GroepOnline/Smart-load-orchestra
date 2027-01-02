import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import ts from "typescript";

const mobileRoot = path.resolve(import.meta.dirname, "..");

async function loadMarkdownModule() {
  const source = fs.readFileSync(path.join(mobileRoot, "src/lib/markdown.ts"), "utf8");
  const transpiled = ts.transpileModule(source, {
    compilerOptions: {
      module: ts.ModuleKind.ESNext,
      target: ts.ScriptTarget.ES2022,
    },
  });
  const encoded = Buffer.from(transpiled.outputText, "utf8").toString("base64");
  return import(`data:text/javascript;base64,${encoded}`);
}

test("renderSafeMarkdown renders markdown constructs and neutralizes XSS", async () => {
  const { renderSafeMarkdown, formatAnnotationLocation, annotationTone } = await loadMarkdownModule();

  const md = [
    "## Build Summary",
    "",
    "Status: **passed** with `0` warnings and [docs](https://example.com/docs).",
    "",
    "- First item",
    "- Second item",
    "",
    "| Check | Result |",
    "| --- | --- |",
    "| Unit | OK |",
    "",
    "```go",
    "fmt.Println(1 < 2)",
    "```",
  ].join("\n");

  const html = renderSafeMarkdown(md);
  assert.match(html, /<h4 class="md-heading">Build Summary<\/h4>/);
  assert.match(html, /<strong>passed<\/strong>/);
  assert.match(html, /<code>0<\/code>/);
  assert.match(html, /<a href="https:\/\/example\.com\/docs" target="_blank" rel="noopener noreferrer">docs<\/a>/);
  assert.match(html, /<ul class="md-list"><li>First item<\/li><li>Second item<\/li><\/ul>/);
  assert.match(
    html,
    /<table class="md-table"><thead><tr><th>Check<\/th><th>Result<\/th><\/tr><\/thead><tbody><tr><td>Unit<\/td><td>OK<\/td><\/tr><\/tbody><\/table>/,
  );
  assert.match(html, /<pre class="md-code"><code>fmt\.Println\(1 &lt; 2\)<\/code><\/pre>/);

  const xss = renderSafeMarkdown("<script>alert(1)</script><img src=x onerror=alert(2)> [click](javascript:alert(3))");
  assert.doesNotMatch(xss, /<script/i);
  assert.doesNotMatch(xss, /<img/i);
  assert.doesNotMatch(xss, /javascript:/i);
  assert.match(xss, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/);

  assert.equal(
    formatAnnotationLocation({ level: "error", file: "pkg/a.go", line: 10, end_line: 12, col: 4, message: "boom" }),
    "pkg/a.go:10:4",
  );
  assert.equal(formatAnnotationLocation({ level: "notice", message: "ok" }), "");
  assert.equal(annotationTone("error"), "err");
  assert.equal(annotationTone("warning"), "warn");
  assert.equal(annotationTone("notice"), "info");
});

test("JobSheet and JobAttemptsPanel wire AttemptEvidenceCard for summary and annotations", () => {
  const jobSheet = fs.readFileSync(path.join(mobileRoot, "src/components/JobSheet.svelte"), "utf8");
  const attemptsPanel = fs.readFileSync(path.join(mobileRoot, "src/components/JobAttemptsPanel.svelte"), "utf8");
  const evidenceCard = fs.readFileSync(path.join(mobileRoot, "src/components/AttemptEvidenceCard.svelte"), "utf8");

  assert.match(jobSheet, /AttemptEvidenceCard/);
  assert.match(attemptsPanel, /AttemptEvidenceCard/);
  assert.match(evidenceCard, /renderSafeMarkdown/);
  assert.match(evidenceCard, /Step summary/);
  assert.match(evidenceCard, /Annotations/);
});
