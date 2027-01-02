import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";

const mobileRoot = path.resolve(import.meta.dirname, "..");
const distDir = path.resolve(mobileRoot, "../../internal/mobileui/dist");

test("PWA index.html and manifest meet iPhone Safari 10-point contract", () => {
  const html = fs.readFileSync(path.join(distDir, "index.html"), "utf8");
  assert.match(html, /viewport-fit=cover/, "missing viewport-fit=cover");
  assert.match(html, /name="theme-color"/, "missing theme-color meta");
  assert.match(html, /rel="manifest"\s+href="\/app\/manifest\.webmanifest"/, "missing manifest link");
  assert.match(html, /rel="apple-touch-icon".*href="\/app\/apple-touch-icon\.png"/, "missing apple-touch-icon");
  assert.match(html, /apple-mobile-web-app-capable/, "missing apple-mobile-web-app-capable");
  assert.doesNotMatch(
    html,
    /cdn\.tailwindcss\.com|fonts\.googleapis\.com/,
    "must not load external CDN scripts or fonts",
  );

  const manifest = JSON.parse(fs.readFileSync(path.join(distDir, "manifest.webmanifest"), "utf8"));
  assert.equal(manifest.start_url, "/app");
  assert.equal(manifest.scope, "/app/");
  assert.equal(manifest.display, "standalone");
  assert.ok(Array.isArray(manifest.icons) && manifest.icons.length >= 2);
  for (const icon of manifest.icons) {
    const file = path.join(distDir, icon.src.replace(/^\/app\//, ""));
    assert.ok(fs.existsSync(file), `missing icon ${file}`);
    assert.ok(fs.statSync(file).size > 100, `icon ${file} too small`);
  }
});

test("scoped service worker exists and only caches /app shell assets", () => {
  const sw = fs.readFileSync(path.join(distDir, "sw.js"), "utf8");
  assert.match(sw, /url\.pathname\.startsWith\("\/app"\)/);
  assert.doesNotMatch(sw, /\/v1\/control|\/v1\/telemetry/);
});

test("all web/mobile source files stay within 500-line budget and have zero HTML tables", () => {
  const srcDir = path.join(mobileRoot, "src");
  const walk = (dir) => {
    const out = [];
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...walk(full));
      else out.push(full);
    }
    return out;
  };
  const files = walk(srcDir);
  assert.ok(files.length >= 15, "expected modular Svelte 5 component structure");
  for (const file of files) {
    const content = fs.readFileSync(file, "utf8");
    const lines = content.split("\n").length;
    assert.ok(lines <= 500, `${path.relative(mobileRoot, file)} has ${lines} lines (> 500)`);
    if (file.endsWith(".svelte")) {
      assert.doesNotMatch(
        content,
        /<table[\s>]/i,
        `${path.relative(mobileRoot, file)} must not use desktop HTML tables`,
      );
    }
  }
});
