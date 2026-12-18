#!/usr/bin/env python3
"""Compute the next immutable SemVer tag from Conventional Commits."""

import argparse
import re
import sys

_PRERELEASE_ID = r"(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
SEMVER_RE = re.compile(
    r"^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)"
    rf"(?:-({_PRERELEASE_ID}(?:\.{_PRERELEASE_ID})*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$",
)
CONV_RE = re.compile(r"^([a-z][a-z0-9-]*)(?:\([^)]+\))?(!)?:\s+", re.IGNORECASE)
TRAILER_RE = re.compile(r"^(?:BREAKING[ -]CHANGE|[A-Za-z0-9-]+)(?::\s+\S|\s+#\S)")
BREAKING_FOOTER_RE = re.compile(r"^BREAKING[ -]CHANGE:\s+\S")


class InvalidSemVerError(ValueError):
    """Raised when a baseline Git tag is not a valid SemVer string."""

    def __init__(self, latest_tag: str) -> None:
        super().__init__(f"invalid semver tag: {latest_tag!r}")


def _parse_semver(latest_tag: str) -> tuple[int, int, int, str]:
    match = SEMVER_RE.fullmatch(latest_tag.strip())
    if not match:
        raise InvalidSemVerError(latest_tag)
    return (
        int(match.group(1)),
        int(match.group(2)),
        int(match.group(3)),
        match.group(4) or "",
    )


def _split_paragraphs(message: str) -> list[list[str]]:
    normalized = message.replace("\r\n", "\n").replace("\r", "\n")
    paragraphs: list[list[str]] = []
    current: list[str] = []
    for line in normalized.split("\n"):
        if line.strip():
            current.append(line)
        elif current:
            paragraphs.append(current)
            current = []
    if current:
        paragraphs.append(current)
    return paragraphs


def _is_trailer_paragraph(paragraph: list[str]) -> bool:
    if not paragraph or not TRAILER_RE.match(paragraph[0]):
        return False
    in_breaking = False
    for line in paragraph:
        if in_breaking:
            continue
        if BREAKING_FOOTER_RE.match(line):
            in_breaking = True
            continue
        if line[:1].isspace() or TRAILER_RE.match(line):
            continue
        return False
    return True


def _has_breaking_footer(paragraphs: list[list[str]]) -> bool:
    """Return True if any trailing trailer paragraph has a BREAKING CHANGE trailer."""
    for paragraph in reversed(paragraphs[1:]):
        if not _is_trailer_paragraph(paragraph):
            return False
        if any(BREAKING_FOOTER_RE.match(line) for line in paragraph):
            return True
    first_body = paragraphs[0][1:]
    if first_body and _is_trailer_paragraph(first_body):
        return any(BREAKING_FOOTER_RE.match(line) for line in first_body)
    return False


def _classify_message(message: str) -> str:
    paragraphs = _split_paragraphs(message)
    if not paragraphs:
        return "patch"
    if _has_breaking_footer(paragraphs):
        return "major"
    subject = paragraphs[0][0].strip()
    conv = CONV_RE.match(subject)
    if not conv:
        return "patch"
    ctype, bang = conv.group(1).lower(), conv.group(2)
    if bang:
        return "major"
    if ctype == "feat":
        return "minor"
    return "patch"


def _determine_bump(messages: list[str]) -> str:
    bump = "patch"
    for message in messages:
        level = _classify_message(message)
        if level == "major":
            return "major"
        if level == "minor":
            bump = "minor"
    return bump


def _apply_bump(major: int, minor: int, patch: int, bump: str) -> tuple[int, int, int]:
    if bump == "major":
        if major == 0:
            return (0, minor + 1, 0)
        return (major + 1, 0, 0)
    if bump == "minor":
        return (major, minor + 1, 0)
    return (major, minor, patch + 1)


def compute_next(
    latest_tag: str,
    subjects: list[str],
    prerelease_override: str | None = None,
) -> str:
    """Compute the next SemVer tag from a baseline tag and commit messages."""
    major, minor, patch, _ = _parse_semver(latest_tag)
    prerelease = prerelease_override or ""

    cleaned = [message for message in subjects if message.strip()]
    if not cleaned:
        return ""

    bump = _determine_bump(cleaned)
    major, minor, patch = _apply_bump(major, minor, patch, bump)
    suffix = f"-{prerelease}" if prerelease else ""
    return f"v{major}.{minor}.{patch}{suffix}"


def main() -> int:
    """CLI entrypoint reading commit subjects or NUL-delimited messages from stdin."""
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
