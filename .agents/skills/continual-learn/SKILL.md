---
name: continual-learn
description: Record a verified repository lesson or maintenance change with evidence and validate the resulting log.
---

Keep the scope local unless an organization change was requested. Check the existing entries in [.agents/learn](../../learn/) for a matching fix. Include one reproducible cause, its remedy and a concrete PR or commit. Replace the sample values before running.

```bash
python3 scripts/cloud-agent-learn.py add-learning --layer repo --insight "$lesson" --confidence high --source "$evidence"
python3 scripts/cloud-agent-learn.py lint --layer repo
git diff -- .agents/learn
```

For a durable change use `add-change --layer repo --summary "$summary" --why "$reason" --evidence "$evidence"` instead of add-learning. Review the diff before committing. Do not copy prompts, credentials, personal data or raw session logs. If lint reports overflow, inspect the entries before pruning.

[Operations](../../learn/AUTOMATIONS.md) documents optional audit and session tooling. Recording a lesson needs no browser, network call or automatic hook.
