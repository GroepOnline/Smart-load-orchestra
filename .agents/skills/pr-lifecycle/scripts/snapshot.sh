#!/bin/sh
# Read-only GitHub snapshot. No PR bodies, credentials or logs in output.
set -eu
[ "$#" -ge 1 ] && [ "$#" -le 2 ] || { echo 'usage: snapshot.sh OWNER/REPO [NUMBER]' >&2; exit 2; }
repo=$1
case "$repo" in ''|*[!A-Za-z0-9._/-]*|*/*/*|/*|*/|*..*) exit 2 ;; */*) ;; *) exit 2 ;; esac
if [ "$#" = 2 ]; then
  case "$2" in ''|*[!0-9]*|0*) exit 2 ;; esac
  exec gh pr view "$2" --repo "$repo" \
    --json number,url,state,baseRefName,headRefOid,mergeStateStatus,reviewDecision,mergeCommit,autoMergeRequest,statusCheckRollup \
    --jq '{number,url,state,baseRefName,headRefOid,mergeStateStatus,reviewDecision,merge:.mergeCommit.oid,auto:.autoMergeRequest.mergeMethod,checks:([(.statusCheckRollup // [])[]|(if .conclusion == "" or .conclusion == null then (.state // .status) else .conclusion end)] | group_by(.) | map({status:.[0],count:length}))}'
fi
base=$(gh api "repos/$repo" --jq .default_branch)
gh api "repos/$repo/commits/$base" --jq '.sha'
gh api --paginate "repos/$repo/pulls?state=open&per_page=100" --jq '.[]|["open",.number,.head.sha,.head.ref,.title]|@tsv'
gh api --paginate "repos/$repo/branches?per_page=100" --jq '.[]|["branch",.commit.sha,.name]|@tsv'
gh api "repos/$repo/pulls?state=closed&sort=updated&direction=desc&per_page=20" --jq '.[]|[(if .merged_at then "merged" else "closed" end),.number,.title]|@tsv'
