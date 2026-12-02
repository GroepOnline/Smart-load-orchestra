#!/usr/bin/env python3
import argparse
import json
import re
import sys


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", required=True)
    parser.add_argument("--target-sha", required=True)
    parser.add_argument("--run-id", required=True, type=int)
    parser.add_argument("--expected-profile", default="")
    args = parser.parse_args()

    with open(args.evidence, encoding="utf-8") as handle:
        evidence = json.load(handle)

    problems = []
    if evidence.get("schema_version") != 1:
        problems.append("schema_version is not 1")
    if evidence.get("sha") != args.target_sha:
        problems.append(f"sha={evidence.get('sha')} does not match release target")
    if evidence.get("run_id") != args.run_id:
        problems.append("run_id does not match the selected verification run")
    profile = evidence.get("profile", "")
    if not re.fullmatch(r"m[0-4]", profile):
        problems.append(f"invalid cumulative profile {profile!r}")
    elif args.expected_profile:
        actual_rank = int(profile[1])
        expected_rank = int(args.expected_profile[1:])
        if actual_rank < expected_rank:
            problems.append(f"tag requires at least {args.expected_profile}, evidence has {profile}")

    if problems:
        print("invalid milestone release evidence:", file=sys.stderr)
        for problem in problems:
            print(f"- {problem}", file=sys.stderr)
        return 1
    print(profile)
    return 0


if __name__ == "__main__":
    sys.exit(main())
