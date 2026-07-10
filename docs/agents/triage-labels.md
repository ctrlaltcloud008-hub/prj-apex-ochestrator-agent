# Triage Labels

This repo uses a canonical five-state triage system for issues and work items.

## Label vocabulary

| Label | Meaning | Next step |
|-------|---------|-----------|
| `needs-triage` | Maintainer hasn't evaluated yet | Review and decide |
| `needs-info` | Waiting on reporter/stakeholder | Gather more details |
| `ready-for-agent` | Fully specified; agent-ready | Agent picks it up |
| `ready-for-human` | Needs human implementation | Human developer picks it up |
| `wontfix` | Will not be actioned | Close and document why |

## Using labels in markdown files

In `.scratch/<feature>/issue.md`, include a labels section:

```markdown
## Labels
- needs-triage
```

When triaging, update this section to move the issue through the workflow. Each issue should have exactly one label at any time.

## Workflow

```
needs-triage
    ↓
    ├→ needs-info (gather details)
    │    ↓
    │    (details provided)
    │    ↓
    └→ ready-for-agent or ready-for-human
         ↓
         (work completes)
         ↓
         (close issue)

    ├→ wontfix (decided won't fix)
         ↓
         (document decision, close)
```

The `triage` and `to-issues` skills read these labels to understand issue state and decide readiness for automation.
