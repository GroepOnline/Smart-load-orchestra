#!/usr/bin/env python3
# managed-by: chefgroep continual-learn v1
"""learn-log — org SSOT for two-layer CHANGELOG / LEARNED / operations.log.

Repos install a working copy as scripts/cloud-agent-learn.py via install-into-repo.sh.

Layers:
  repo  git-tracked files under <repo>/.agents/learn/
  org   runtime files under ~/.local/share/chefgroep/learn/org/
        (snapshot-persisted; promote into this skill's org/ to commit)

Grammar matches skill-log v1 (dated entries, evidence required, secret scan).
Stdlib only. Exit 0 ok, 1 usage/refused, 2 lint failures.
"""

from __future__ import annotations

import argparse
import datetime
import fcntl
import hashlib
import hmac
import json
import os
import platform
import re
import socket
import sys
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import contextmanager
from pathlib import Path

FORMAT_MARKER = "<!-- format: learn-log v1 -->"
ACTIVE_CAP = 15
WEAK_EVIDENCE = {"", "none", "n/a", "na", "todo", "-", "tbd"}
CONFIDENCES = ("high", "medium", "low")
OPS_MAX_BYTES = 2_000_000
OPS_KEEP_LINES = 1500
EXTERNAL_QUEUE_CAP = 1000
EXTERNAL_FLUSH_BATCH = 20
LAYERS = ("repo", "org")

SECRET_PATTERNS = [
    (re.compile(r"tskey-[A-Za-z0-9-]{6,}"), "tailscale key (tskey-)"),
    (re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}"), "github token (gh?_)"),
    # Detection pattern for ChefGroep's own agent-token format. REVIEW.md §2
    # forbids literal `cgat_` prefixes in Go auth code so the check cannot be
    # satisfied by a token string; this is the opposite use — refusing to store
    # one — and it lives in tooling, not in the auth path.
    (re.compile(r"\bcgat_[A-Za-z0-9_-]{16,}"), "chefgroep agent token (cgat_)"),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"), "api key (sk-)"),
    (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "aws access key (AKIA)"),
    (
        re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:[^@\s]+@"),
        "DSN with credentials",
    ),
]
URL_RE = re.compile(r"https?://\S+")
BLOB_RE = re.compile(r"[A-Za-z0-9+/=]{41,}")
# A git object id is the evidence format this log asks for (short SHA .. 40-hex
# SHA-1 .. 64-hex SHA-256). The length bound belongs in this regex: bounding a
# `{41,}` match with a separate `len(blob) <= 40` check is unreachable, and that
# is how this exemption silently stopped accepting SHA-256 evidence.
HEX_EVIDENCE_RE = re.compile(r"^[0-9a-f]{7,64}$")
ENTRY_RE = re.compile(r"^## \[(\d{4}-\d{2}-\d{2})\] (.+)$")
LEARN_RE = re.compile(
    r"^- \[(\d{4}-\d{2}-\d{2})\] \((high|medium|low)\) (.+) — source: (.+)$",
    re.S,
)


def today() -> str:
    return datetime.date.today().isoformat()


def now_iso() -> str:
    return datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def scan_secrets(text: str) -> list[str]:
    findings: list[str] = []
    for rx, label in SECRET_PATTERNS:
        if rx.search(text):
            findings.append(label)
    stripped = URL_RE.sub(" ", text)
    for blob in BLOB_RE.findall(stripped):
        if HEX_EVIDENCE_RE.match(blob):
            continue
        findings.append("long secret-like blob")
        break
    return findings


def refuse_secrets(*parts: str) -> None:
    findings = scan_secrets("\n".join(parts))
    if findings:
        sys.exit(
            "cloud-agent-learn: refused, input looks like it contains secrets: "
            + "; ".join(findings)
        )


def repo_root() -> Path:
    env = os.environ.get("CHEF_LEARN_REPO_ROOT")
    if env:
        return Path(env).expanduser().resolve()
    here = Path(__file__).resolve().parent.parent
    if (here / ".agents").is_dir() or (here / ".cursor").is_dir():
        return here
    cur = Path.cwd()
    for p in [cur, *cur.parents]:
        if ((p / ".agents").is_dir() or (p / ".cursor").is_dir()) and (
            p / "scripts"
        ).is_dir():
            return p
    return here


def repo_slug() -> str:
    return repo_root().name.strip() or "repo"


def runtime_root() -> Path:
    env = os.environ.get("CHEF_LEARN_RUNTIME_ROOT")
    if env:
        return Path(env).expanduser().resolve()
    return Path.home() / ".local" / "share" / "chefgroep" / "learn"


def tracked_org_dir() -> Path | None:
    env = os.environ.get("CHEF_LEARN_ORG_TRACKED")
    if env:
        p = Path(env).expanduser().resolve()
        return p if p.is_dir() else None
    sibling = (
        repo_root().parent / "chefgroep-skills" / "skills" / "continual-learn" / "org"
    )
    if sibling.is_dir():
        return sibling
    return None


def embedded_org_dir() -> Path | None:
    """When this CLI is shipped inside the org skill, org markdown is the tracked org/ dir."""
    here = Path(__file__).resolve()
    skill_dir = here.parent.parent
    if (
        here.parent.name == "scripts"
        and skill_dir.name == "continual-learn"
        and (skill_dir / "SKILL.md").is_file()
    ):
        return skill_dir / "org"
    return None


def layer_md_dir(layer: str) -> Path:
    if layer == "repo":
        root = repo_root()
        agents = root / ".agents" / "learn"
        if agents.is_dir():
            return agents
        legacy = root / ".cursor" / "learn"
        if legacy.is_dir():
            # An existing `.cursor/learn` is where this repo's learnings already
            # are. A repo that has a `.agents/` directory for skills but never
            # migrated would otherwise silently start a second, empty history.
            return legacy
        return agents
    if layer == "org":
        env = os.environ.get("CHEF_LEARN_ORG_ROOT")
        if env:
            return Path(env).expanduser().resolve()
        embedded = embedded_org_dir()
        if embedded is not None:
            return embedded
        return runtime_root() / "org"
    raise SystemExit(f"cloud-agent-learn: unknown layer {layer!r}")


def ops_path(layer: str) -> Path:
    if layer == "repo":
        return runtime_root() / "repo" / repo_slug() / "operations.log"
    if layer == "org":
        return runtime_root() / "org" / "operations.log"
    raise SystemExit(f"cloud-agent-learn: unknown layer {layer!r}")


def external_queue_dir() -> Path:
    return runtime_root() / "external-queue"


def external_dead_dir() -> Path:
    return runtime_root() / "external-dead-letter"


def hook_platform() -> str:
    explicit = os.environ.get("CHEF_LEARN_AGENT_PLATFORM", "").strip()
    if explicit:
        return explicit[:40]
    if os.environ.get("CURSOR_PROJECT_DIR") or os.environ.get("CURSOR_AGENT_ID"):
        return "cursor"
    if os.environ.get("CLAUDE_PROJECT_DIR") or os.environ.get("CLAUDE_CODE"):
        return "claude-code"
    return "unknown"


def append_jsonl(path: Path, row: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = (json.dumps(row, separators=(",", ":"), sort_keys=True) + "\n").encode()
    lock_fd = os.open(
        path.with_suffix(path.suffix + ".lock"), os.O_RDWR | os.O_CREAT, 0o600
    )
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, payload)
        finally:
            os.close(fd)
        rotate_ops(path)
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def safe_webhook_url() -> str:
    url = (
        os.environ.get("CHEF_LEARN_WEBHOOK_URL")
        or os.environ.get("CHEF_HOOK_WEBHOOK_URL")
        or ""
    ).strip()
    if not url:
        return ""
    parsed = urllib.parse.urlparse(url)
    localhost = parsed.hostname in {"127.0.0.1", "localhost", "::1"}
    # CHEF_LEARN_WEBHOOK_ALLOW_HTTP used to permit plaintext http to any host. The
    # request carries the bearer token (Authorization) and the HMAC signature, so
    # that opt-in put credentials on the wire; loopback is the only exception left.
    if parsed.scheme == "http" and not localhost:
        raise ValueError(
            "external webhook must use https; http is only allowed for localhost"
        )
    if parsed.scheme not in {"http", "https"}:
        raise ValueError(
            "external webhook must use https; http is only allowed for localhost"
        )
    if not parsed.netloc or parsed.username or parsed.password:
        raise ValueError(
            "external webhook URL must have a host and no embedded credentials"
        )
    if parsed.query or parsed.fragment:
        raise ValueError("external webhook URL must not contain a query or fragment")
    return url


def external_payload(row: dict[str, object]) -> dict[str, object]:
    session = str(row.get("session") or "")
    payload: dict[str, object] = {
        "schemaVersion": 1,
        "eventId": row["eventId"],
        "timestamp": row["ts"],
        "event": row["event"],
        "reason": row.get("reason", ""),
        "agentPlatform": row.get("agentPlatform", "unknown"),
        "repo": repo_slug(),
        "sessionHash": hashlib.sha256(session.encode()).hexdigest()[:16]
        if session
        else "",
        "hostHash": hashlib.sha256(socket.gethostname().encode()).hexdigest()[:12],
        "os": platform.system().lower(),
    }
    if os.environ.get("CHEF_LEARN_WEBHOOK_INCLUDE_SUMMARY") == "1":
        payload["summary"] = row.get("summary", "")
    return payload


def enqueue_external(payload: dict[str, object]) -> Path:
    queue = external_queue_dir()
    queue.mkdir(parents=True, exist_ok=True)
    timestamp = str(payload["timestamp"]).replace(":", "")
    path = queue / f"{timestamp}-{payload['eventId']}.json"
    tmp = path.with_suffix(".tmp")
    data = json.dumps(payload, separators=(",", ":"), sort_keys=True)
    refuse_secrets(data)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, data.encode())
    finally:
        os.close(fd)
    os.replace(tmp, path)
    queued = sorted(queue.glob("*.json"))
    for overflow in queued[:-EXTERNAL_QUEUE_CAP]:
        overflow.unlink(missing_ok=True)
    return path


def webhook_headers(data: bytes) -> dict[str, str]:
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "chefgroep-continual-learn/1",
        "Idempotency-Key": json.loads(data)["eventId"],
    }
    token = os.environ.get("CHEF_LEARN_WEBHOOK_TOKEN", "")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    key = os.environ.get("CHEF_LEARN_WEBHOOK_HMAC_KEY", "")
    if key:
        digest = hmac.new(key.encode(), data, hashlib.sha256).hexdigest()
        headers["X-Chef-Learn-Signature"] = f"sha256={digest}"
    return headers


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


def flush_external(limit: int = EXTERNAL_FLUSH_BATCH) -> tuple[int, int]:
    try:
        url = safe_webhook_url()
    except ValueError:
        return 0, len(list(external_queue_dir().glob("*.json")))
    if not url:
        return 0, 0
    try:
        timeout = min(
            10.0, max(0.2, float(os.environ.get("CHEF_LEARN_WEBHOOK_TIMEOUT", "1.5")))
        )
    except ValueError:
        timeout = 1.5
    sent = 0
    queue = external_queue_dir()
    queue.mkdir(parents=True, exist_ok=True)
    lock_fd = os.open(queue / ".flush.lock", os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0, len(list(queue.glob("*.json")))
        for path in sorted(queue.glob("*.json"))[: max(1, limit)]:
            try:
                data = path.read_bytes()
                request = urllib.request.Request(
                    url, data=data, headers=webhook_headers(data), method="POST"
                )
                opener = urllib.request.build_opener(NoRedirect)
                with opener.open(request, timeout=timeout) as response:
                    if not 200 <= response.status < 300:
                        raise urllib.error.HTTPError(
                            url, response.status, "non-2xx", response.headers, None
                        )
                path.unlink(missing_ok=True)
                sent += 1
            except urllib.error.HTTPError as exc:
                if 400 <= exc.code < 500 and exc.code not in {408, 425, 429}:
                    dead = external_dead_dir()
                    dead.mkdir(parents=True, exist_ok=True)
                    os.replace(path, dead / path.name)
                break
            except (OSError, ValueError, json.JSONDecodeError, urllib.error.URLError):
                break
        return sent, len(list(queue.glob("*.json")))
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def changelog_skeleton(layer: str) -> str:
    return f"# Changelog — {layer}\n\n{FORMAT_MARKER}\n"


def learned_skeleton(layer: str) -> str:
    return (
        f"# Learned — {layer}\n\n{FORMAT_MARKER}\n\n## Active\n\n"
        "## History\n\n<details><summary>superseded / pruned entries</summary>\n\n"
        "</details>\n"
    )


def load_or_init(path: Path, skeleton: str) -> str:
    if path.exists():
        return path.read_text(encoding="utf-8")
    return skeleton


@contextmanager
def locked_directory(path: Path):
    # Replacing a file changes its inode. Lock the stable parent across the
    # whole read/modify/replace, including first use by concurrent workers.
    path.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def write(path: Path, text: str) -> None:
    with tempfile.NamedTemporaryFile(
        dir=path.parent, delete=False, mode="w", encoding="utf-8"
    ) as out:
        tmp = Path(out.name)
        try:
            out.write(text)
            out.flush()
            if path.exists():
                tmp.chmod(path.stat().st_mode & 0o777)
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)


def split_learned(text: str) -> tuple[str, list[str], str, str]:
    pre, _, rest = text.partition("## Active\n")
    _active, _, hist = rest.partition("## History\n")
    hbody, _, hend = hist.partition("</details>")
    entries = [
        e.rstrip()
        for e in re.split(r"\n(?=- \[)", _active)
        if e.strip().startswith("- [")
    ]
    return pre, entries, hbody, hend


def learned_format_error(text: str) -> str | None:
    """Reject ambiguous boundaries before any command can discard notes."""
    for heading in ("## Active", "## History"):
        if text.count(heading + "\n") != 1 or "\n" + heading + "\n" not in text:
            return f"expected exactly one {heading} section"
    if FORMAT_MARKER not in text:
        return "missing learn-log v1 marker"
    active, separator, history = text.split("## Active\n", 1)[1].partition(
        "## History\n"
    )
    if not separator or "</details>" not in history:
        return "invalid history section"
    if active.strip() and not active.lstrip().startswith("- ["):
        return "unrecognised notes in Active"
    return None


def refuse_unrecognised(path: Path, text: str) -> None:
    if error := learned_format_error(text):
        sys.exit(f"cloud-agent-learn: refusing to rewrite {path.name}: {error}")


def cmd_init(args: argparse.Namespace) -> None:
    layer = args.layer
    md = layer_md_dir(layer)
    tracked = tracked_org_dir() if layer == "org" else None
    for name, skeleton in (
        ("CHANGELOG.md", changelog_skeleton),
        ("LEARNED.md", learned_skeleton),
    ):
        path = md / name
        if not path.exists():
            source = tracked / name if tracked else None
            write(
                path,
                source.read_text(encoding="utf-8")
                if source and source.is_file()
                else skeleton(layer),
            )
    ops_path(layer).parent.mkdir(parents=True, exist_ok=True)
    print(f"init {layer}: md={md} ops={ops_path(layer)}")


def cmd_paths(args: argparse.Namespace) -> None:
    payload = {
        "repoRoot": str(repo_root()),
        "runtimeRoot": str(runtime_root()),
        "trackedOrg": str(tracked_org_dir() or ""),
        "layers": {
            layer: {
                "md": str(layer_md_dir(layer)),
                "changelog": str(layer_md_dir(layer) / "CHANGELOG.md"),
                "learned": str(layer_md_dir(layer) / "LEARNED.md"),
                "operationsLog": str(ops_path(layer)),
            }
            for layer in LAYERS
        },
    }
    if args.json:
        print(json.dumps(payload, indent=2))
        return
    print(f"repoRoot={payload['repoRoot']}")
    print(f"runtimeRoot={payload['runtimeRoot']}")
    print(f"trackedOrg={payload['trackedOrg'] or '(none)'}")
    for layer, info in payload["layers"].items():
        print(f"{layer}: md={info['md']} ops={info['operationsLog']}")


def cmd_add_change(args: argparse.Namespace) -> None:
    for label, val in (("--summary", args.summary), ("--why", args.why)):
        if not val.strip():
            sys.exit(f"cloud-agent-learn: {label} must not be empty")
    ev = args.evidence.strip()
    if ev.lower() in WEAK_EVIDENCE or len(ev) < 6:
        sys.exit(
            "cloud-agent-learn: refused, --evidence must be concrete "
            "(command output, PR, SHA, transcript id)"
        )
    refuse_secrets(args.summary, args.why, ev)
    md = layer_md_dir(args.layer)
    path = md / "CHANGELOG.md"
    text = load_or_init(path, changelog_skeleton(args.layer))
    entry = (
        f"\n## [{today()}] {args.summary.strip()}\n"
        f"Why: {args.why.strip()}\nEvidence: {ev}\n"
    )
    if entry in text:
        print(f"change already recorded in {path}")
        return
    if FORMAT_MARKER in text:
        head, tail = text.split(FORMAT_MARKER, 1)
        text = head + FORMAT_MARKER + entry + tail
    else:
        text = changelog_skeleton(args.layer) + entry + text
    write(path, text)
    print(f"added change entry to {path}")


def cmd_add_learning(args: argparse.Namespace) -> None:
    if not args.insight.strip():
        sys.exit("cloud-agent-learn: --insight must not be empty")
    src = args.source.strip()
    if src.lower() in WEAK_EVIDENCE or len(src) < 6:
        sys.exit(
            "cloud-agent-learn: refused, --source must point at real evidence "
            "(transcript id, PR, incident, commit)"
        )
    refuse_secrets(args.insight, src)
    md = layer_md_dir(args.layer)
    path = md / "LEARNED.md"
    text = load_or_init(path, learned_skeleton(args.layer))
    entry = (
        f"- [{today()}] ({args.confidence}) {args.insight.strip()} — source: {src}\n"
    )
    refuse_unrecognised(path, text)
    if "\n" + entry in text:
        print(f"learning already recorded in {path}")
        return
    head, tail = text.split("## Active\n", 1)
    rest = tail.lstrip("\n")
    # Keep the section break when Active is empty: the entry line already ends
    # in a newline, but History needs its blank line to stay a block boundary.
    spacer = "\n" if not rest.startswith("- [") else ""
    write(path, f"{head}## Active\n\n{entry}{spacer}{rest}")
    print(f"added learning to {path}")


def cmd_prune(args: argparse.Namespace) -> None:
    path = layer_md_dir(args.layer) / "LEARNED.md"
    if not path.exists():
        print(f"nothing to prune, {path} does not exist")
        return
    text = path.read_text(encoding="utf-8")
    refuse_unrecognised(path, text)
    pre, entries, hbody, hend = split_learned(text)
    keep, moved = [], []
    for e in entries:
        (moved if "[superseded]" in e else keep).append(e)
    if len(keep) > ACTIVE_CAP:
        moved.extend(keep[ACTIVE_CAP:])
        keep = keep[:ACTIVE_CAP]
    hlines = hbody.rstrip() + "\n" + "".join(e + "\n" for e in moved)
    out = (
        pre
        + "## Active\n\n"
        + "".join(e + "\n" for e in keep)
        + "\n## History\n"
        + hlines
        + "\n</details>"
        + hend
    )
    write(path, out)
    print(
        f"pruned {path}: {len(moved)} "
        f"entr{'y' if len(moved) == 1 else 'ies'} moved to History, {len(keep)} active"
    )


def lint_layer(layer: str) -> list[str]:
    errors: list[str] = []
    md = layer_md_dir(layer)
    cpath = md / "CHANGELOG.md"
    lpath = md / "LEARNED.md"
    if cpath.exists():
        text = cpath.read_text(encoding="utf-8")
        if scan_secrets(text):
            errors.append(
                f"{layer} CHANGELOG.md: secret-like content (details omitted)"
            )
        for b in re.split(r"\n(?=## \[)", text):
            if not b.strip().startswith("## ["):
                continue
            first = b.strip().splitlines()[0]
            m = ENTRY_RE.match(first)
            if not m:
                errors.append(
                    f"{layer} CHANGELOG.md: malformed entry header (details omitted)"
                )
                continue
            lines = b.strip().splitlines()
            if (
                len(lines) < 3
                or not lines[1].startswith("Why: ")
                or not lines[2].startswith("Evidence: ")
            ):
                errors.append(
                    f"{layer} CHANGELOG.md: entry [{m.group(1)}] missing Why:/Evidence: lines"
                )
                continue
            ev = lines[2][len("Evidence: ") :].strip()
            if ev.lower() in WEAK_EVIDENCE or len(ev) < 6:
                errors.append(
                    f"{layer} CHANGELOG.md: entry [{m.group(1)}] has weak evidence"
                )
    if lpath.exists():
        text = lpath.read_text(encoding="utf-8")
        if scan_secrets(text):
            errors.append(f"{layer} LEARNED.md: secret-like content (details omitted)")
        if error := learned_format_error(text):
            errors.append(f"{layer} LEARNED.md: {error}")
        _pre, entries, _hbody, _hend = split_learned(text)
        if len(entries) > ACTIVE_CAP:
            errors.append(
                f"{layer} LEARNED.md: {len(entries)} active entries exceed "
                f"the cap of {ACTIVE_CAP} — run prune"
            )
        for e in entries:
            first = " ".join(line.strip() for line in e.splitlines())
            if not LEARN_RE.match(first):
                errors.append(
                    f"{layer} LEARNED.md: malformed active entry (details omitted)"
                )
            if "[superseded]" in e:
                errors.append(
                    f"{layer} LEARNED.md: [superseded] entry still in Active — run prune"
                )
    return errors


def cmd_lint(args: argparse.Namespace) -> None:
    layers = LAYERS if args.layer == "all" else (args.layer,)
    errors: list[str] = []
    for layer in layers:
        errors.extend(lint_layer(layer))
    if errors:
        for e in errors:
            print(f"LINT {e}")
        sys.exit(2)
    print(f"lint {','.join(layers)}: clean")


def rotate_ops(path: Path) -> None:
    if not path.exists() or path.stat().st_size <= OPS_MAX_BYTES:
        return
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    keep = lines[-OPS_KEEP_LINES:]
    path.write_text("\n".join(keep) + "\n", encoding="utf-8")


def cmd_ops(args: argparse.Namespace) -> None:
    event = (args.event or "").strip()
    if not event:
        sys.exit("cloud-agent-learn: --event must not be empty")
    summary = (args.summary or event).strip()
    reason = (args.reason or "").strip()[:80]
    refuse_secrets(event, summary, args.session or "", reason)
    layers = LAYERS if args.layer == "all" else (args.layer,)
    row = {
        "schemaVersion": 1,
        "eventId": str(uuid.uuid4()),
        "ts": now_iso(),
        "event": event[:80],
        "session": (args.session or "")[:80],
        "summary": summary[:240],
        "reason": reason,
        "agentPlatform": (args.agent_platform or hook_platform())[:40],
        "repo": repo_slug(),
    }
    for layer in layers:
        path = ops_path(layer)
        row_out = dict(row)
        row_out["layer"] = layer
        append_jsonl(path, row_out)
        if not args.quiet:
            print(f"ops {layer}: {path}")
    try:
        webhook = safe_webhook_url()
    except ValueError as exc:
        if not args.quiet:
            print(f"external disabled: {exc}", file=sys.stderr)
        webhook = ""
    if webhook:
        enqueue_external(external_payload(row))
        if not args.defer_external:
            # Hook path: one bounded request only. `external-flush` drains batches.
            sent, pending = flush_external(1)
            if not args.quiet:
                print(f"external: sent={sent} pending={pending}")


def cmd_ops_show(args: argparse.Namespace) -> None:
    path = ops_path(args.layer)
    if not path.exists():
        print(f"no operations log at {path}")
        return
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    n = max(1, args.tail)
    for line in lines[-n:]:
        print(line)


def cmd_external_flush(args: argparse.Namespace) -> None:
    try:
        url = safe_webhook_url()
    except ValueError as exc:
        sys.exit(f"cloud-agent-learn: {exc}")
    if not url:
        sys.exit("cloud-agent-learn: CHEF_LEARN_WEBHOOK_URL is not set")
    sent, pending = flush_external(args.limit)
    payload = {"sent": sent, "pending": pending}
    print(
        json.dumps(payload) if args.json else f"external: sent={sent} pending={pending}"
    )


def cmd_external_status(args: argparse.Namespace) -> None:
    queue = external_queue_dir()
    dead = external_dead_dir()
    payload = {
        "configured": bool(
            (
                os.environ.get("CHEF_LEARN_WEBHOOK_URL")
                or os.environ.get("CHEF_HOOK_WEBHOOK_URL")
                or ""
            ).strip()
        ),
        "pending": len(list(queue.glob("*.json"))),
        "deadLetter": len(list(dead.glob("*.json"))),
        "queue": str(queue),
    }
    print(
        json.dumps(payload)
        if args.json
        else " ".join(f"{k}={v}" for k, v in payload.items())
    )


def main() -> None:
    p = argparse.ArgumentParser(prog="cloud-agent-learn", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("init", help="create skeletons for a layer")
    a.add_argument("--layer", default="all", choices=(*LAYERS, "all"))
    a.set_defaults(fn=cmd_init)

    a = sub.add_parser("paths", help="print resolved layer paths")
    a.add_argument("--json", action="store_true")
    a.set_defaults(fn=cmd_paths)

    a = sub.add_parser("add-change", help="log a change with evidence")
    a.add_argument("--layer", default="repo", choices=LAYERS)
    a.add_argument("--summary", required=True)
    a.add_argument("--why", required=True)
    a.add_argument("--evidence", required=True)
    a.set_defaults(fn=cmd_add_change)

    a = sub.add_parser("add-learning", help="log a mistake + the correct fix")
    a.add_argument("--layer", default="repo", choices=LAYERS)
    a.add_argument("--insight", required=True)
    a.add_argument("--confidence", required=True, choices=CONFIDENCES)
    a.add_argument("--source", required=True)
    a.set_defaults(fn=cmd_add_learning)

    a = sub.add_parser("prune", help="move superseded/overflow learnings to History")
    a.add_argument("--layer", default="repo", choices=LAYERS)
    a.set_defaults(fn=cmd_prune)

    a = sub.add_parser("lint", help="check format, evidence, and secret hygiene")
    a.add_argument("--layer", default="all", choices=(*LAYERS, "all"))
    a.set_defaults(fn=cmd_lint)

    a = sub.add_parser("ops", help="append one JSONL operations.log line (hook path)")
    a.add_argument("--layer", default="all", choices=(*LAYERS, "all"))
    a.add_argument("--event", required=True)
    a.add_argument("--summary", default="")
    a.add_argument("--session", default="")
    a.add_argument("--reason", default="")
    a.add_argument("--agent-platform", default="")
    a.add_argument(
        "--defer-external",
        action="store_true",
        help="enqueue external audit without a network request (session-end path)",
    )
    a.add_argument("--quiet", action="store_true")
    a.set_defaults(fn=cmd_ops)

    a = sub.add_parser("ops-show", help="print the last N operations.log lines")
    a.add_argument("--layer", default="repo", choices=LAYERS)
    a.add_argument("--tail", type=int, default=20)
    a.set_defaults(fn=cmd_ops_show)

    a = sub.add_parser("external-flush", help="retry queued external audit events")
    a.add_argument("--limit", type=int, default=EXTERNAL_FLUSH_BATCH)
    a.add_argument("--json", action="store_true")
    a.set_defaults(fn=cmd_external_flush)

    a = sub.add_parser("external-status", help="show external audit queue state")
    a.add_argument("--json", action="store_true")
    a.set_defaults(fn=cmd_external_status)

    args = p.parse_args()
    if args.cmd not in {"init", "add-learning", "add-change", "prune"}:
        args.fn(args)
        return
    layers = LAYERS if args.layer == "all" else (args.layer,)
    for layer in layers:
        args.layer = layer
        with locked_directory(layer_md_dir(layer)):
            args.fn(args)


if __name__ == "__main__":
    main()
