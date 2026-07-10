# Issue Tracker: Local Markdown

Issues for this repo live as markdown files under `.scratch/` instead of a remote issue tracker. This approach works well for solo projects and keeps issue context close to the code.

## Structure

```
.scratch/
├── feature-name/
│   ├── issue.md
│   └── notes.md
└── another-feature/
    └── issue.md
```

Each feature or bug gets its own directory under `.scratch/`. The primary issue file is `issue.md`; additional notes and context can be kept alongside.

## Creating an issue

Create a `.scratch/<feature-name>/issue.md` file with:

```markdown
# Feature/Bug title

## Description
What is this about?

## Labels
- needs-triage

## Context
Any relevant context or links.
```

## Triage workflow

As you triage, update the `## Labels` section in the markdown file:

- **needs-triage** — you haven't evaluated it yet
- **needs-info** — waiting on more details before proceeding
- **ready-for-agent** — fully specified; an agent can pick it up with no human context
- **ready-for-human** — requires human implementation
- **wontfix** — will not be actioned

When an issue is ready, skills like `to-issues` and `triage` will read from these `.scratch/` files.

## Benefits

- Issues stay in version control alongside code
- No external dependency; works offline
- Easy to reference in commits and PRs
- Full history in git
