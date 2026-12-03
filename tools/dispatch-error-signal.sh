#!/usr/bin/env bash
# Relay one error signal into the GitHub error-to-insight workflow.
#
# Alertmanager, Sentry or any other webhook source posts to a small authenticated
# relay owned by the operator; that relay calls this script with the webhook JSON.
# The script forwards the payload as a repository_dispatch event so the
# Error-to-insight workflow can aggregate it with CI failures.
#
# Usage:
#   GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra \
#     tools/dispatch-error-signal.sh alertmanager /tmp/alertmanager.json
#
# Event types accepted by .github/workflows/error-to-insight.yml:
#   alertmanager  Alertmanager v4 webhook payload
#   sentry        Sentry issue webhook payload
#   error-batch   Any payload chef-cli insight can auto-detect
#
# Requires: gh (authenticated with a token that can create repository
# dispatches) and jq. Never pass credentials inside the payload; the workflow
# and chef-cli insight redact secret-looking field names before rendering.
set -euo pipefail

event_type="${1:-}"
payload_path="${2:-}"
repo="${GITHUB_REPOSITORY:-GroepOnline/Smart-load-orchestra}"

usage() {
  echo "usage: $0 <alertmanager|sentry|error-batch> <payload.json>" >&2
  exit 2
}

case "${event_type}" in
  alertmanager | sentry | error-batch) ;;
  *) usage ;;
esac
[[ -n "${payload_path}" && -f "${payload_path}" ]] || usage
[[ "${repo}" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || {
  echo "invalid GITHUB_REPOSITORY: ${repo}" >&2
  exit 2
}

jq -e 'type == "object"' "${payload_path}" >/dev/null || {
  echo "payload must be a JSON object: ${payload_path}" >&2
  exit 2
}

jq -n \
  --arg event_type "${event_type}" \
  --slurpfile payload "${payload_path}" \
  '{event_type: $event_type, client_payload: $payload[0]}' |
  gh api "repos/${repo}/dispatches" --input -
