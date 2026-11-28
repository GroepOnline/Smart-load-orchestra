# Automations — repo

| Trigger | Command |
| --- | --- |
| Missing Chrome profile | `bash scripts/cloud-agent-chrome.sh init` |
| Take site logins to another VM | `bash scripts/cloud-agent-chrome.sh export --yes` |
| Restore logins | `bash scripts/cloud-agent-chrome.sh import <tarball> --yes` |
| Mistake + correct fix | `python3 scripts/cloud-agent-learn.py add-learning --layer repo --insight "…" --confidence high --source "transcript:…"` |
| Cross-repo mistake | same with `--layer org` |
| Durable change | `python3 scripts/cloud-agent-learn.py add-change --layer repo --summary "…" --why "…" --evidence "SHA / PR"` |
| External audit queue | `python3 scripts/cloud-agent-learn.py external-status --json` |
| Retry external audit | `python3 scripts/cloud-agent-learn.py external-flush --json` |
