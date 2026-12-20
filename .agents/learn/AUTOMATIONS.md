# Local agent operations

This checkout provides command-line tools. Hook registration depends on the host. Inspect the active configuration before assuming a hook is running.

| Task | Local command |
| --- | --- |
| Locate the active files | `python3 scripts/cloud-agent-learn.py paths --json` |
| Check repository lessons | `python3 scripts/cloud-agent-learn.py lint --layer repo` |
| Record a verified fix | [continual-learn](../skills/continual-learn/SKILL.md) |
| Inspect the audit queue | `python3 scripts/cloud-agent-learn.py external-status --json` |
| Inspect supported browser operations | `bash scripts/cloud-agent-chrome.sh --help` |

The repository layer writes tracked Markdown. Operations logs are local runtime data. An organization write, external audit flush or session transfer requires its own authorized task. Keep browser profiles, cookies and archives out of the repository.

## Pull requests

Use [pr-lifecycle](../skills/pr-lifecycle/SKILL.md) before opening, updating or consolidating proposals. Use the repository verification skill before publication.
