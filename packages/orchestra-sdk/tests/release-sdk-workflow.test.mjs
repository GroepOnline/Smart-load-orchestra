import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { runBoundedCommand } from "./bounded-command.mjs";

const sdkRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const repoRoot = path.resolve(sdkRoot, "..", "..");
const workflowPath = path.join(repoRoot, ".github", "workflows", "release-sdks.yml");
const realNpmPath = execFileSync("which", ["npm"], { encoding: "utf8", timeout: 10_000 }).trim();

const GATE_TIMEOUT_MS = 15_000;
const STAGE_REAL_TIMEOUT_MS = 120_000;
const STAGE_FAST_TIMEOUT_MS = 30_000;
const PUBLISH_TIMEOUT_MS = 15_000;

function extractStepRun(workflowText, stepName) {
  const lines = workflowText.split(/\r?\n/);
  const marker = `- name: ${stepName}`;
  const stepIdx = lines.findIndex((line) => line.trim() === marker);
  assert.notEqual(stepIdx, -1, `workflow missing step ${stepName}`);
  let runIdx = -1;
  for (let i = stepIdx + 1; i < lines.length; i++) {
    const trimmed = lines[i].trim();
    if (trimmed.startsWith("- name:") || trimmed.startsWith("- uses:")) break;
    if (trimmed === "run: |") {
      runIdx = i;
      break;
    }
  }
  assert.notEqual(runIdx, -1, `step ${stepName} missing multiline run: |`);
  const body = [];
  let indent = -1;
  for (let i = runIdx + 1; i < lines.length; i++) {
    const line = lines[i];
    if (line.trim() === "") {
      body.push("");
      continue;
    }
    const leading = line.match(/^ */)[0].length;
    if (indent === -1) indent = leading;
    if (leading < indent) break;
    body.push(line.slice(indent));
  }
  return `${body.join("\n")}\n`;
}

function parseGithubOutputs(filePath) {
  const out = {};
  if (!fs.existsSync(filePath)) return out;
  for (const line of fs.readFileSync(filePath, "utf8").split(/\r?\n/)) {
    if (!line) continue;
    const eq = line.indexOf("=");
    if (eq > 0) out[line.slice(0, eq)] = line.slice(eq + 1);
  }
  return out;
}

function writeExecutable(filePath, content) {
  fs.writeFileSync(filePath, content, { mode: 0o755 });
}

function createFakeWorkspace(tmpRoot, sdkVariantComment) {
  const workDir = path.join(tmpRoot, "repo");
  const pkgDest = path.join(workDir, "packages", "orchestra-sdk");
  fs.mkdirSync(path.dirname(pkgDest), { recursive: true });
  fs.cpSync(sdkRoot, pkgDest, {
    recursive: true,
    filter: (src) => {
      const base = path.basename(src);
      return base !== "node_modules" && base !== "dist";
    },
  });
  const indexPath = path.join(pkgDest, "src", "index.ts");
  fs.appendFileSync(indexPath, `\nexport const __testVariant = ${JSON.stringify(sdkVariantComment)};\n`);
  return workDir;
}

function createFakeNpmShim(binDir, registryFile, invocationsFile, prebuiltDistDir) {
  const shimPath = path.join(binDir, "npm");
  const nodeModulesSrc = path.join(sdkRoot, "node_modules");
  const sdkDistSrc = path.join(sdkRoot, "dist");
  const script = `#!/usr/bin/env node
const { execFileSync } = require("node:child_process");
const crypto = require("node:crypto");
const fs = require("node:fs");
const path = require("node:path");
const zlib = require("node:zlib");

const args = process.argv.slice(2);
const realNpm = ${JSON.stringify(realNpmPath)};
const registryFile = ${JSON.stringify(registryFile)};
const invocationsFile = ${JSON.stringify(invocationsFile)};
const nodeModulesSrc = ${JSON.stringify(nodeModulesSrc)};
const prebuiltDistDir = ${JSON.stringify(prebuiltDistDir || "")};
const sdkDistSrc = ${JSON.stringify(sdkDistSrc)};

const cmd = args[0] || "";
const fastMode = process.env.FAKE_NPM_FAST_BUILD_PACK === "1";

function recordInvocation(extra = {}) {
  if (invocationsFile) {
    fs.appendFileSync(invocationsFile, JSON.stringify({ cmd, args, ...extra }) + "\\n");
  }
}

function readRegistry() {
  if (!fs.existsSync(registryFile)) return { versions: {}, distTags: {}, publishes: [] };
  return JSON.parse(fs.readFileSync(registryFile, "utf8"));
}
function writeRegistry(state) {
  fs.writeFileSync(registryFile, JSON.stringify(state, null, 2));
}

function buildTarHeader(name, size) {
  const nameBuf = Buffer.from(name, "utf8");
  if (nameBuf.length > 100) {
    throw new Error("tar entry name exceeds 100 bytes: " + name);
  }
  const header = Buffer.alloc(512, 0);
  nameBuf.copy(header, 0);
  header.write("0000644\\0", 100, "ascii");
  header.write("0000000\\0", 108, "ascii");
  header.write("0000000\\0", 116, "ascii");
  header.write(size.toString(8).padStart(11, "0") + "\\0", 124, "ascii");
  header.write("00000000000\\0", 136, "ascii");
  header.fill(0x20, 148, 156);
  header.write("0", 156, "ascii");
  header.write("ustar\\0", 257, "ascii");
  header.write("00", 263, "ascii");
  let sum = 0;
  for (let i = 0; i < 512; i += 1) sum += header[i];
  header.write(sum.toString(8).padStart(6, "0") + "\\0 ", 148, "ascii");
  return header;
}

function collectPackFiles(cwd, pkg) {
  const relPaths = new Set(["package.json"]);
  const patterns = Array.isArray(pkg.files) ? pkg.files : [];
  function walk(absPath, relPath) {
    const stat = fs.statSync(absPath);
    if (stat.isDirectory()) {
      for (const entry of fs.readdirSync(absPath).sort()) {
        walk(path.join(absPath, entry), relPath + "/" + entry);
      }
      return;
    }
    if (stat.isFile()) relPaths.add(relPath);
  }
  for (const entry of patterns) {
    const clean = entry.replace(/^\\.\\//, "").replace(/\\/$/, "");
    const abs = path.join(cwd, clean);
    if (fs.existsSync(abs)) walk(abs, clean);
  }
  return Array.from(relPaths).sort();
}

function writeDeterministicTgz(cwd, pkg, destDir) {
  const files = collectPackFiles(cwd, pkg);
  const chunks = [];
  for (const rel of files) {
    const data = fs.readFileSync(path.join(cwd, rel));
    chunks.push(buildTarHeader("package/" + rel, data.length));
    chunks.push(data);
    const rem = data.length % 512;
    if (rem !== 0) chunks.push(Buffer.alloc(512 - rem, 0));
  }
  chunks.push(Buffer.alloc(1024, 0));
  const gzipped = zlib.gzipSync(Buffer.concat(chunks), { level: 6 });
  gzipped.writeUInt32LE(0, 4);
  gzipped[9] = 3;
  const safeName = pkg.name.replace(/^@/, "").replace(/\\//g, "-");
  const tarballName = safeName + "-" + pkg.version + ".tgz";
  fs.writeFileSync(path.join(destDir, tarballName), gzipped);
  return tarballName;
}

if (cmd === "ci") {
  recordInvocation();
  const pkg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package.json"), "utf8"));
  const lock = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package-lock.json"), "utf8"));
  if (lock.version !== pkg.version || !lock.packages || !lock.packages[""] || lock.packages[""].version !== pkg.version) {
    console.error("npm error code EUSAGE: package-lock.json version mismatch");
    process.exit(1);
  }
  fs.symlinkSync(nodeModulesSrc, path.join(process.cwd(), "node_modules"), "dir");
  process.exit(0);
}
if (cmd === "run" && args[1] === "build") {
  if (process.env.FAKE_NPM_BUILD_EXIT) {
    recordInvocation({ mode: "simulated-failure" });
    console.error("simulated npm run build failure");
    process.exit(Number(process.env.FAKE_NPM_BUILD_EXIT));
  }
  const distSource = prebuiltDistDir && fs.existsSync(prebuiltDistDir)
    ? prebuiltDistDir
    : fs.existsSync(sdkDistSrc)
      ? sdkDistSrc
      : "";
  if (fastMode && distSource) {
    recordInvocation({ mode: "fast-reuse" });
    if (!fs.existsSync(path.join(process.cwd(), "node_modules"))) {
      console.error("node_modules missing before npm run build");
      process.exit(1);
    }
    const pkg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package.json"), "utf8"));
    if (!pkg.scripts || !pkg.scripts.build) {
      console.error("package.json missing build script");
      process.exit(1);
    }
    const outDist = path.join(process.cwd(), "dist");
    fs.rmSync(outDist, { recursive: true, force: true });
    fs.cpSync(distSource, outDist, { recursive: true });
    const srcIndex = fs.readFileSync(path.join(process.cwd(), "src", "index.ts"), "utf8");
    const srcDigest = crypto.createHash("sha256").update(srcIndex).digest("hex");
    fs.writeFileSync(path.join(outDist, "__test_variant.js"), "export const __srcDigest = " + JSON.stringify(srcDigest) + ";\\n");
    process.exit(0);
  }
  recordInvocation({ mode: "real" });
  execFileSync(realNpm, args, {
    stdio: "inherit",
    timeout: 110_000,
    env: {
      ...process.env,
      NPM_CONFIG_UPDATE_NOTIFIER: "false",
      NPM_CONFIG_FUND: "false",
      NPM_CONFIG_AUDIT: "false",
      NPM_CONFIG_OFFLINE: "true",
    },
  });
  if (prebuiltDistDir && !fs.existsSync(prebuiltDistDir)) {
    fs.cpSync(path.join(process.cwd(), "dist"), prebuiltDistDir, { recursive: true });
  }
  process.exit(0);
}
if (cmd === "pack") {
  if (fastMode) {
    recordInvocation({ mode: "fast-pack" });
    if (!args.includes("--ignore-scripts")) {
      console.error("expected --ignore-scripts on npm pack");
      process.exit(1);
    }
    const destIdx = args.indexOf("--pack-destination");
    const destDir = destIdx >= 0 ? args[destIdx + 1] : process.cwd();
    const pkg = JSON.parse(fs.readFileSync(path.join(process.cwd(), "package.json"), "utf8"));
    const tarballName = writeDeterministicTgz(process.cwd(), pkg, destDir);
    process.stdout.write(tarballName + "\\n");
    process.exit(0);
  }
  recordInvocation({ mode: "real" });
  execFileSync(realNpm, args, {
    stdio: "inherit",
    timeout: 60_000,
    env: {
      ...process.env,
      NPM_CONFIG_UPDATE_NOTIFIER: "false",
      NPM_CONFIG_FUND: "false",
      NPM_CONFIG_AUDIT: "false",
      NPM_CONFIG_OFFLINE: "true",
    },
  });
  process.exit(0);
}
if (cmd === "view") {
  recordInvocation();
  const spec = args[1];
  const state = readRegistry();
  if (process.env.FAKE_NPM_VIEW_ERROR) {
    console.error(process.env.FAKE_NPM_VIEW_ERROR);
    process.exit(1);
  }
  const entry = state.versions[spec];
  if (!entry) {
    console.error("npm error code E404\\nnpm error 404 Not Found - GET " + spec);
    process.exit(1);
  }
  process.stdout.write(JSON.stringify(entry.dist) + "\\n");
  process.exit(0);
}
if (cmd === "publish") {
  recordInvocation();
  const tarballPath = args[1];
  const tagIdx = args.indexOf("--tag");
  const distTag = tagIdx >= 0 ? args[tagIdx + 1] : "latest";
  const packedPkg = JSON.parse(
    execFileSync("tar", ["-xOf", tarballPath, "package/package.json"], { encoding: "utf8", timeout: 10_000 }),
  );
  const spec = packedPkg.name + "@" + packedPkg.version;
  const buf = fs.readFileSync(tarballPath);
  const integrity = "sha512-" + crypto.createHash("sha512").update(buf).digest("base64");
  const shasum = crypto.createHash("sha1").update(buf).digest("hex");
  const state = readRegistry();
  if (state.versions[spec]) {
    console.error("npm error code EPUBLISHCONFLICT: cannot overwrite " + spec);
    process.exit(1);
  }
  state.versions[spec] = { version: packedPkg.version, distTag, dist: { integrity, shasum } };
  state.distTags[distTag] = packedPkg.version;
  state.publishes.push({ spec, version: packedPkg.version, distTag, integrity, shasum });
  writeRegistry(state);
  process.exit(0);
}
recordInvocation();
console.error("unexpected npm subcommand: " + args.join(" "));
process.exit(99);
`;
  writeExecutable(shimPath, script);
}

const workflowText = fs.readFileSync(workflowPath, "utf8");
const gateScript = extractStepRun(workflowText, "Verify immutable release tag and commit SHA");
const stageScript = extractStepRun(workflowText, "Stage and pack @groeponline/orchestra-sdk");
const publishScript = extractStepRun(workflowText, "Publish @groeponline/orchestra-sdk tarball");

async function runReleaseGate({
  tag,
  sourceSha,
  headSha = sourceSha,
  tagSha = sourceSha,
  draft = false,
  prerelease,
  releaseTagName = tag,
}) {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "slo-gate-"));
  try {
    const binDir = path.join(tmp, "bin");
    fs.mkdirSync(binDir, { recursive: true });
    writeExecutable(
      path.join(binDir, "git"),
      `#!/bin/bash\nset -euo pipefail\nif [[ "$1" == "rev-parse" && "$2" == "HEAD" ]]; then echo ${JSON.stringify(headSha)}; exit 0; fi\nexit 99\n`,
    );
    const releaseObj = {
      draft,
      prerelease,
      tag_name: releaseTagName,
      published_at: "2026-12-31T10:00:00Z",
    };
    const tagRefObj = { object: { type: "commit", sha: tagSha } };
    writeExecutable(
      path.join(binDir, "gh"),
      `#!/usr/bin/env node
const args = process.argv.slice(2);
if (args[0] === "api" && args[1].includes("/releases/tags/")) {
  process.stdout.write(${JSON.stringify(JSON.stringify(releaseObj))});
  process.exit(0);
}
if (args[0] === "api" && args[1].includes("/git/ref/tags/")) {
  process.stdout.write(${JSON.stringify(JSON.stringify(tagRefObj))});
  process.exit(0);
}
process.exit(99);
`,
    );
    const outFile = path.join(tmp, "github-output.txt");
    const res = await runBoundedCommand("bash", ["-eu", "-o", "pipefail", "-c", gateScript], {
      env: {
        ...process.env,
        PATH: `${binDir}:${process.env.PATH}`,
        GITHUB_REPOSITORY: "GroepOnline/Smart-load-orchestra",
        GITHUB_OUTPUT: outFile,
        SOURCE_SHA: sourceSha,
        RELEASE_TAG: tag,
      },
      timeoutMs: GATE_TIMEOUT_MS,
    });
    return { status: res.status, stdout: res.stdout, stderr: res.stderr, outputs: parseGithubOutputs(outFile) };
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
}

async function runStageAndPublish({
  workDir,
  binDir,
  runnerTemp,
  releaseTag,
  releaseVersion,
  npmDistTag,
  fastBuildPack = false,
  extraEnv = {},
}) {
  const stageOutFile = path.join(runnerTemp, "stage-output.txt");
  fs.rmSync(stageOutFile, { force: true });
  const baseEnv = {
    ...process.env,
    NPM_CONFIG_UPDATE_NOTIFIER: "false",
    NPM_CONFIG_FUND: "false",
    NPM_CONFIG_AUDIT: "false",
    NPM_CONFIG_OFFLINE: "true",
    ...(fastBuildPack ? { FAKE_NPM_FAST_BUILD_PACK: "1" } : {}),
    ...extraEnv,
    PATH: `${binDir}:${process.env.PATH}`,
    RUNNER_TEMP: runnerTemp,
    GITHUB_OUTPUT: stageOutFile,
    RELEASE_TAG: releaseTag,
    RELEASE_VERSION: releaseVersion,
    NPM_DIST_TAG: npmDistTag,
  };
  const stageRes = await runBoundedCommand("bash", ["-eu", "-o", "pipefail", "-c", stageScript], {
    cwd: workDir,
    env: baseEnv,
    timeoutMs: fastBuildPack ? STAGE_FAST_TIMEOUT_MS : STAGE_REAL_TIMEOUT_MS,
  });
  const stageOutputs = parseGithubOutputs(stageOutFile);
  if (stageRes.status !== 0) {
    return { stageRes, stageOutputs, pubRes: null };
  }
  if (stageOutputs.orchestra_sdk_pending !== "true") {
    return { stageRes, stageOutputs, pubRes: null };
  }
  const pubRes = await runBoundedCommand("bash", ["-eu", "-o", "pipefail", "-c", publishScript], {
    cwd: workDir,
    env: {
      ...baseEnv,
      TARBALL_PATH: stageOutputs.orchestra_sdk_tarball,
      PACKAGE_NAME: stageOutputs.orchestra_sdk_name,
      RELEASE_VERSION: stageOutputs.orchestra_sdk_version,
      EXPECTED_INTEGRITY: stageOutputs.orchestra_sdk_integrity,
      NPM_DIST_TAG: npmDistTag,
    },
    timeoutMs: PUBLISH_TIMEOUT_MS,
  });
  return { stageRes, stageOutputs, pubRes };
}

test("release-sdks.yml release-gate enforces tag, SHA, and prerelease invariants", async () => {
  const sha = "a".repeat(40);
  const shaOther = "b".repeat(40);

  const okMilestone = await runReleaseGate({ tag: "v0.51.2-m4", sourceSha: sha, prerelease: true });
  assert.equal(okMilestone.status, 0, okMilestone.stderr);
  assert.deepEqual(okMilestone.outputs, {
    publish: "true",
    release_tag: "v0.51.2-m4",
    release_version: "0.51.2-m4",
    npm_dist_tag: "milestone",
  });

  const okStable = await runReleaseGate({ tag: "v0.51.3", sourceSha: sha, prerelease: false });
  assert.equal(okStable.status, 0, okStable.stderr);
  assert.deepEqual(okStable.outputs, {
    publish: "true",
    release_tag: "v0.51.3",
    release_version: "0.51.3",
    npm_dist_tag: "latest",
  });

  assert.notEqual((await runReleaseGate({ tag: "v0.51.2-m4", sourceSha: sha, prerelease: false })).status, 0);
  assert.notEqual((await runReleaseGate({ tag: "v0.51.3", sourceSha: sha, prerelease: true })).status, 0);
  assert.notEqual(
    (await runReleaseGate({ tag: "v0.51.3", sourceSha: sha, tagSha: shaOther, prerelease: false })).status,
    0,
  );
  assert.notEqual((await runReleaseGate({ tag: "v0.51.3", sourceSha: sha, draft: true, prerelease: false })).status, 0);
  assert.notEqual((await runReleaseGate({ tag: "v0.51.3-rc1", sourceSha: sha, prerelease: true })).status, 0);
});

function readNpmInvocations(filePath) {
  if (!fs.existsSync(filePath)) return [];
  return fs
    .readFileSync(filePath, "utf8")
    .split(/\r?\n/)
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

test("release-sdks.yml stage step uses npm pack --ignore-scripts to avoid double prepack build", () => {
  assert.match(
    stageScript,
    /\bnpm pack\b[^\n]*--ignore-scripts\b/,
    "Stage and pack step must pass --ignore-scripts to npm pack since npm run build already executed",
  );
  assert.match(
    workflowText,
    /NPM_CONFIG_UPDATE_NOTIFIER:\s*"?false"?/,
    "Stage and pack step must disable npm update notifier",
  );
});

test("release-sdks.yml publishes distinct consecutive milestones, stable after milestone, idempotent retry, and rejects mutated bytes", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "slo-sdk-pub-"));
  try {
    const binDir = path.join(tmp, "bin");
    const runnerTemp = path.join(tmp, "runner-temp");
    const registryFile = path.join(tmp, "registry.json");
    const invocationsFile = path.join(tmp, "npm-invocations.jsonl");
    const prebuiltDistDir = path.join(tmp, "prebuilt-dist");
    fs.mkdirSync(binDir, { recursive: true });
    fs.mkdirSync(runnerTemp, { recursive: true });
    createFakeNpmShim(binDir, registryFile, invocationsFile, prebuiltDistDir);

    const workOld = createFakeWorkspace(path.join(tmp, "w1"), "old-sdk-src");
    const workNew = createFakeWorkspace(path.join(tmp, "w2"), "changed-sdk-src");

    // 1. First milestone release v0.51.2-m4 + old SDK src -> real tsc + real npm pack -> publishes @0.51.2-m4
    const r1 = await runStageAndPublish({
      workDir: workOld,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.2-m4",
      releaseVersion: "0.51.2-m4",
      npmDistTag: "milestone",
      fastBuildPack: false,
    });
    assert.equal(r1.stageRes.status, 0, r1.stageRes.stderr);
    assert.equal(r1.stageOutputs.orchestra_sdk_pending, "true");
    assert.equal(r1.stageOutputs.orchestra_sdk_version, "0.51.2-m4");
    assert.equal(r1.pubRes.status, 0, r1.pubRes.stderr);
    // Checked-in manifest in workOld must remain untouched at 0.1.0 (isolated staging).
    assert.equal(
      JSON.parse(fs.readFileSync(path.join(workOld, "packages/orchestra-sdk/package.json"), "utf8")).version,
      "0.1.0",
    );

    // 2. Consecutive milestone release v0.51.3-m4 + changed SDK src -> reuses prebuilt dist, publishes @0.51.3-m4
    const r2 = await runStageAndPublish({
      workDir: workNew,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.3-m4",
      releaseVersion: "0.51.3-m4",
      npmDistTag: "milestone",
      fastBuildPack: true,
    });
    assert.equal(r2.stageRes.status, 0, r2.stageRes.stderr);
    assert.equal(r2.stageOutputs.orchestra_sdk_pending, "true");
    assert.equal(r2.pubRes.status, 0, r2.pubRes.stderr);

    let reg = JSON.parse(fs.readFileSync(registryFile, "utf8"));
    assert.equal(reg.distTags.milestone, "0.51.3-m4");
    assert.equal(reg.distTags.latest, undefined, "milestone releases must never touch latest dist-tag");
    assert.notEqual(
      reg.versions["@groeponline/orchestra-sdk@0.51.2-m4"].dist.integrity,
      reg.versions["@groeponline/orchestra-sdk@0.51.3-m4"].dist.integrity,
    );

    // 3. Stable release v0.51.3 following milestone -> publishes @0.51.3 and updates latest dist-tag
    const r3 = await runStageAndPublish({
      workDir: workNew,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.3",
      releaseVersion: "0.51.3",
      npmDistTag: "latest",
      fastBuildPack: true,
    });
    assert.equal(r3.stageRes.status, 0, r3.stageRes.stderr);
    assert.equal(r3.stageOutputs.orchestra_sdk_pending, "true");
    assert.equal(r3.pubRes.status, 0, r3.pubRes.stderr);

    reg = JSON.parse(fs.readFileSync(registryFile, "utf8"));
    assert.equal(reg.distTags.latest, "0.51.3");
    assert.equal(reg.publishes.length, 3);

    // 4. Same-version same-bytes retry for v0.51.3-m4 -> idempotent skip with zero extra publish
    const r4 = await runStageAndPublish({
      workDir: workNew,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.3-m4",
      releaseVersion: "0.51.3-m4",
      npmDistTag: "milestone",
      fastBuildPack: true,
    });
    assert.equal(r4.stageRes.status, 0, r4.stageRes.stderr);
    assert.equal(r4.stageOutputs.orchestra_sdk_pending, "false");
    assert.equal(r4.pubRes, null);
    assert.equal(JSON.parse(fs.readFileSync(registryFile, "utf8")).publishes.length, 3);

    // 5. Same-version changed-bytes rejection for v0.51.3-m4 -> fails closed with integrity mismatch
    const r5 = await runStageAndPublish({
      workDir: workOld,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.3-m4",
      releaseVersion: "0.51.3-m4",
      npmDistTag: "milestone",
      fastBuildPack: true,
    });
    assert.notEqual(r5.stageRes.status, 0, "changed bytes under existing version must fail closed");
    assert.match(r5.stageRes.stderr + r5.stageRes.stdout, /Registry integrity mismatch/);

    // 6. Non-404 registry lookup failure -> fails closed instead of treating as unpublished
    const r6 = await runStageAndPublish({
      workDir: workNew,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.4",
      releaseVersion: "0.51.4",
      npmDistTag: "latest",
      fastBuildPack: true,
      extraEnv: { FAKE_NPM_VIEW_ERROR: "npm error code E500: upstream unavailable" },
    });
    assert.notEqual(r6.stageRes.status, 0, "non-404 registry error must fail closed");
    assert.match(r6.stageRes.stderr + r6.stageRes.stdout, /Failed to query GitHub Packages/);

    // Verify npm pack always passes --ignore-scripts, npm run build runs once per pack (no double prepack tsc),
    // and the first stage run executed real tsc + real npm pack while subsequent cases reused the built artifact.
    const invocations = readNpmInvocations(invocationsFile);
    const buildCalls = invocations.filter((entry) => entry.cmd === "run" && entry.args[1] === "build");
    const packCalls = invocations.filter((entry) => entry.cmd === "pack");
    assert.equal(packCalls.length, 6, "expected 6 npm pack calls across 6 stage runs");
    assert.ok(
      packCalls.every((entry) => entry.args.includes("--ignore-scripts")),
      "every npm pack call must pass --ignore-scripts",
    );
    assert.equal(
      buildCalls.length,
      6,
      "expected exactly 1 npm run build per pack run (prepack must not trigger a second build)",
    );
    assert.equal(
      buildCalls.filter((entry) => entry.mode === "real").length,
      1,
      "expected exactly 1 real tsc build (r1 end-to-end) with remaining cases reusing prebuilt dist",
    );
    assert.equal(
      packCalls.filter((entry) => entry.mode === "real").length,
      1,
      "expected exactly 1 real npm pack (r1 end-to-end) with remaining cases using deterministic fast pack",
    );
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("release-sdks.yml stage step aborts before pack or publish when npm run build fails", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "slo-sdk-build-fail-"));
  try {
    const binDir = path.join(tmp, "bin");
    const runnerTemp = path.join(tmp, "runner-temp");
    const registryFile = path.join(tmp, "registry.json");
    const invocationsFile = path.join(tmp, "npm-invocations.jsonl");
    fs.mkdirSync(binDir, { recursive: true });
    fs.mkdirSync(runnerTemp, { recursive: true });
    createFakeNpmShim(binDir, registryFile, invocationsFile);
    const workDir = createFakeWorkspace(path.join(tmp, "w-fail"), "failing-build-src");

    const res = await runStageAndPublish({
      workDir,
      binDir,
      runnerTemp,
      releaseTag: "v0.51.5",
      releaseVersion: "0.51.5",
      npmDistTag: "latest",
      fastBuildPack: true,
      extraEnv: { FAKE_NPM_BUILD_EXIT: "42" },
    });

    assert.equal(res.stageRes.status, 42, "stage step must propagate npm run build exit status");
    assert.equal(res.stageOutputs.orchestra_sdk_pending, undefined, "failed build must not emit pending output");
    assert.equal(res.pubRes, null, "publish step must not run after a failed build");

    const invocations = readNpmInvocations(invocationsFile);
    assert.equal(invocations.filter((e) => e.cmd === "run" && e.args[1] === "build").length, 1);
    assert.equal(invocations.filter((e) => e.cmd === "pack").length, 0, "npm pack must not run after build failure");
    assert.equal(invocations.filter((e) => e.cmd === "publish").length, 0, "npm publish must not run");
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

async function waitForPidGone(pid, timeoutMs = 2_000) {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    try {
      process.kill(pid, 0);
    } catch (err) {
      if (err && err.code === "ESRCH") return;
      throw err;
    }
    if (Date.now() >= deadline) {
      assert.fail(`expected process ${pid} to terminate within ${timeoutMs}ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test("runBoundedCommand enforces timeout and terminates grandchild process groups", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "slo-timeout-"));
  const pidFile = path.join(tmp, "grandchild.pid");
  const tmpPidFile = `${pidFile}.tmp`;
  let grandchildPid = 0;
  try {
    const startedAt = Date.now();
    await assert.rejects(
      runBoundedCommand(
        "bash",
        [
          "-c",
          `sleep 30 & pid=$!; printf '%s\n' "$pid" > ${JSON.stringify(tmpPidFile)} && mv ${JSON.stringify(tmpPidFile)} ${JSON.stringify(pidFile)}; wait`,
        ],
        {
          env: process.env,
          timeoutMs: 300,
        },
      ),
      /timed out after 300ms/,
    );
    grandchildPid = Number(fs.readFileSync(pidFile, "utf8").trim());
    assert.ok(Number.isInteger(grandchildPid) && grandchildPid > 0, "expected grandchild pid");
    await waitForPidGone(grandchildPid, 2_000);
    assert.ok(
      Date.now() - startedAt < 10_000,
      "expected grandchild to be terminated promptly rather than sleeping 30s",
    );
  } finally {
    if (Number.isInteger(grandchildPid) && grandchildPid > 0) {
      try {
        process.kill(grandchildPid, "SIGKILL");
      } catch {
        // Already exited.
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});

test("runBoundedCommand escalates to SIGKILL and waits for SIGTERM-ignoring grandchild reap", async () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "slo-timeout-sigkill-"));
  const pidFile = path.join(tmp, "grandchild.pid");
  const tmpPidFile = `${pidFile}.tmp`;
  let grandchildPid = 0;
  try {
    const startedAt = Date.now();
    await assert.rejects(
      runBoundedCommand(
        "bash",
        [
          "-c",
          `(trap "" TERM; exec sleep 30) </dev/null >/dev/null 2>&1 & pid=$!; printf '%s\n' "$pid" > ${JSON.stringify(tmpPidFile)} && mv ${JSON.stringify(tmpPidFile)} ${JSON.stringify(pidFile)}; wait`,
        ],
        {
          env: process.env,
          timeoutMs: 300,
          killGraceMs: 100,
        },
      ),
      /timed out after 300ms/,
    );
    grandchildPid = Number(fs.readFileSync(pidFile, "utf8").trim());
    assert.ok(Number.isInteger(grandchildPid) && grandchildPid > 0, "expected grandchild pid");
    await waitForPidGone(grandchildPid, 2_000);
    assert.ok(
      Date.now() - startedAt < 10_000,
      "expected SIGTERM-ignoring grandchild to be SIGKILLed and reaped promptly",
    );
  } finally {
    if (Number.isInteger(grandchildPid) && grandchildPid > 0) {
      try {
        process.kill(grandchildPid, "SIGKILL");
      } catch {
        // Already exited.
      }
    }
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});
