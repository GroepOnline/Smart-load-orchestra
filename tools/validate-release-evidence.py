#!/usr/bin/env python3
import argparse
import json
import re
import sys

VERIFY_CHECKS = {
    "verify",
    "verify (amd64)",
    "verify (arm64)",
    "verify-cluster",
    "verify-cluster (arm64)",
}
VALID_PROFILE_RE = re.compile(r"m[0-4]")


def check_runs(target_sha: str) -> int:
    """Read paginated GitHub checks as JSON lines, without exporting them to the environment."""
    latest = {}
    for line in sys.stdin:
        run = json.loads(line)
        if (
            run.get("head_sha") != target_sha
            or (run.get("app") or {}).get("slug") != "github-actions"
        ):
            continue
        name = run["name"]
        # A newer queued check supersedes an earlier success even without a timestamp.
        if name not in latest or run["id"] > latest[name]["id"]:
            latest[name] = run
    missing = []
    for name in sorted(VERIFY_CHECKS | {"Structural hygiene"}):
        run = latest.get(name)
        if not run:
            missing.append(f"{name}: missing")
        elif run.get("status") != "completed" or run.get("conclusion") != "success":
            missing.append(f"{name}: {run.get('status')}/{run.get('conclusion')}")
    if missing:
        print("Release checks failed", *missing, sep="\n", file=sys.stderr)
        return 1
    print("Release target required checks are green")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-sha", required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--check-runs", action="store_true")
    source.add_argument("--evidence")
    parser.add_argument("--run-id", type=int)
    parser.add_argument("--expected-profile", default="")
    args = parser.parse_args()
    if args.check_runs:
        return check_runs(args.target_sha)
    if args.run_id is None:
        parser.error("--run-id is required with --evidence")

    with open(args.evidence, encoding="utf-8") as handle:
        evidence = json.load(handle)

    problems = []
    if evidence.get("schema_version") != 1:
        problems.append("schema_version is not 1")
    if evidence.get("sha") != args.target_sha:
        problems.append(f"sha={evidence.get('sha')} does not match release target")
    if evidence.get("run_id") != args.run_id:
        problems.append("run_id does not match the selected verification run")
    checks = evidence.get("required_checks")
    if not isinstance(checks, list) or not all(
        name in checks for name in VERIFY_CHECKS
    ):
        problems.append("required_checks does not cover every verification job")
    profile = evidence.get("profile", "")
    if not isinstance(profile, str) or not VALID_PROFILE_RE.fullmatch(profile):
        problems.append(f"invalid cumulative profile {profile!r}")
    elif args.expected_profile:
        if not VALID_PROFILE_RE.fullmatch(args.expected_profile):
            problems.append(f"invalid expected profile {args.expected_profile!r}")
        else:
            actual_rank = int(profile[1:])
            expected_rank = int(args.expected_profile[1:])
            if actual_rank < expected_rank:
                problems.append(
                    f"tag requires at least {args.expected_profile}, evidence has {profile}"
                )

    if problems:
        print("invalid milestone release evidence:", file=sys.stderr)
        for problem in problems:
            print(f"- {problem}", file=sys.stderr)
        return 1
    print(profile)
    return 0


if __name__ == "__main__":
    sys.exit(main())
