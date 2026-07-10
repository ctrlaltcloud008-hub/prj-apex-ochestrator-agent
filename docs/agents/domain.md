# Domain Docs: Single-context Layout

This repo has a single, unified domain context. All project documentation lives at the root level.

## Structure

```
.
├── CONTEXT.md           — domain language, core concepts
├── docs/
│   ├── adr/             — architectural decision records
│   │   ├── ADR-0001.md
│   │   ├── ADR-0002.md
│   │   └── ...
│   └── agents/          — agent skill configuration
└── src/                 — code
```

## CONTEXT.md

This file documents the domain model, terminology, and core abstractions for this project. It's read by skills like:

- `improve-codebase-architecture` — to understand the domain when suggesting refactors
- `diagnose` — to frame debugging and understand system behavior
- `tdd` — to understand requirements and test structure
- `to-prd` — to write specs in the project's language

**When to write/update CONTEXT.md:**
- You introduce new domain terms or concepts
- The project's core responsibilities change
- You want agents to understand a constraint or invariant

**Format:** Prose, lists, diagrams—whatever clarifies the domain. One section per major concept.

## docs/adr/

Architectural Decision Records (ADRs) document *why* the codebase is structured the way it is. Each ADR covers one decision and its trade-offs.

**When to write an ADR:**
- You make a significant architectural choice
- You want to document a constraint or limitation
- You're proposing a refactor and want to record the reasoning

**Naming:** `ADR-NNNN-slug.md`, e.g., `ADR-0001-event-sourcing.md`.

**Format:** Template:
```markdown
# ADR-NNNN: Title

## Status
[Accepted | Proposed | Deprecated]

## Context
Why did this decision matter?

## Decision
What did we decide?

## Consequences
What changed as a result?
```

Skills like `improve-codebase-architecture` read these to understand design intent and avoid contradicting past decisions.

## Maintenance

- Keep CONTEXT.md up-to-date as the project evolves
- Write ADRs when making significant architectural choices
- Link related ADRs: `See also: [[ADR-0002]]`
- Mark deprecated decisions with `[Deprecated]` status
