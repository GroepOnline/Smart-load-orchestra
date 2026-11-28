---
name: continual-learn
description: "Repo/env continual-learn: LEARNED.md + CHANGELOG.md + operations.log hook, and persistent Chrome sessions. Use when logging a mistake+fix or keeping site logins across cloud boots."
invocable-by:
- user
- agent
- subagent
disable-model-invocation: false
chains:
  skills:
  - continual-learn
owner: chefgroep
last_reviewed: '2026-08-14'
---

<!-- managed-by: chefgroep continual-learn v1 -->

# continual-learn (repo)

Thin copy installed by `chefgroep-skills` skill `continual-learn`.

```bash
python3 scripts/cloud-agent-learn.py add-learning --layer repo --insight "wrong; do X" --confidence high --source "transcript:…"
python3 scripts/cloud-agent-learn.py add-learning --layer org --insight "cross-repo; do X" --confidence high --source "transcript:…"
python3 scripts/cloud-agent-learn.py external-status --json
bash scripts/cloud-agent-chrome.sh init
bash scripts/cloud-agent-chrome.sh export --yes
```

Hooks cover Cursor/Claude start, end-of-turn `stop`, and session end. External
audit is optional via `CHEF_LEARN_WEBHOOK_URL` and sends metadata only with
spool/retry. See `.agents/learn/AUTOMATIONS.md`. Never commit cookies. Never
wipe the Chrome profile.
