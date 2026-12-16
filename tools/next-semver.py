#!/usr/bin/env python3
"""Compute the next immutable SemVer tag from Conventional Commits."""

import argparse
import re
import sys

SEMVER_RE = re.compile(
    r"^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    r"(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)
CONV_RE = re.compile(r"^([a-z][a-z0-9-]*)(?:\([^)]+\))?(!)?:\s+")
BREAKING_FOOTER_RE = re.compile(r"^BREAKING[ -]CHANGE:\s*")


def _breaking_change(message: str) -> tuple[str, bool]:
    lines = message.replace("\r\n", "\n").split("\n")
    subject = next((line.strip() for line in lines if line.strip()), "")
    has_footer = any(BREAKING_FOOTER_RE.match(line.strip()) for line in lines)
    return subject, has_footer


def compute_next(
    latest_tag: str, subjects: list[str], prerelease_override: str | None = None
) -> str:
    match = SEMVER_RE.fullmatch(latest_tag.strip())
    if not match:
        raise ValueError(f"invalid semver tag: {latest_tag!r}")
    major, minor, patch = int(match.group(1)), int(match.group(2)), int(match.group(3))
    prerelease = match.group(4) or ""
    if prerelease_override is not None:
        prerelease = prerelease_override

    cleaned = [message for message in subjects if message.strip()]
    if not cleaned:
        return ""

    bump = "patch"
    for message in cleaned:
        subject, has_breaking_footer = _breaking_change(message)
        if has_breaking_footer:
            bump = "major"
            break
        conv = CONV_RE.match(subject)
        if not conv:
            continue
        ctype, bang = conv.group(1), conv.group(2)
        if bang:
            bump = "major"
            break
        if ctype == "feat" and bump != "major":
            bump = "minor"

    if bump == "major":
        if major == 0:
            minor += 1
            patch = 0
        else:
            major += 1
            minor = 0
            patch = 0
    elif bump == "minor":
        minor += 1
        patch = 0
    else:
        patch += 1

    suffix = f"-{prerelease}" if prerelease else ""
    return f"v{major}.{minor}.{patch}{suffix}"


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compute next SemVer tag from Conventional Commits."
    )
    parser.add_argument(
        "--latest-tag", required=True, help="Most recent reachable v* SemVer tag"
    )
    parser.add_argument(
        "--prerelease",
        default=None,
        help="Optional explicit prerelease suffix override",
    )
    parser.add_argument(
        "--full-messages",
        action="store_true",
        help="Read NUL-separated full commit messages instead of one subject per line",
    )
    args = parser.parse_args()

    raw = sys.stdin.read()
    messages = raw.split("\0") if args.full_messages else raw.splitlines()
    try:
        next_tag = compute_next(args.latest_tag, messages, args.prerelease)
    except ValueError as exc:
        print(f"next-semver: {exc}", file=sys.stderr)
        return 2
    if next_tag:
        print(next_tag)
    return 0


if __name__ == "__main__":
    sys.exit(main())
