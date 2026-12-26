# Architecture decision records

Use a record when a choice changes the client contract, a failure mode,
a persisted format or a boundary that several components must maintain.
Keep routine implementation details in the change that introduces them.

## When to write one

Use the issue or investigation to compare options. When a concrete proposal
is ready, add a file here named `NNNN-short-title.md`, using the next free
four-digit number. Cite the motivating issue, experiment and review.
A proposal becomes **Accepted** only when maintainers approve the choice.
Record the date and link to that approval. A merged research note alone
does not establish an accepted decision.

Keep accepted records as history. When a later choice replaces one, mark
the original **Superseded** and link both records. Update the relevant
[architecture](../architecture.md) and [guarantees](../guarantees.md)
sections as the implementation changes. Distinguish approval from rollout.

## Template

```markdown
# NNNN Short decision title

Status — Proposed
Date — YYYY-MM-DD
Related issue and review — links

## Context
Which client or operator outcome is at stake? What fails today?

## Options and evidence
Compare viable options under the same workload and failure assumptions.
Link the reproducer, results and any unresolved uncertainty.

## Decision
State the chosen behavior, scope, rationale and any rejected trade-offs.

## Consequences
Cover operational costs, wire and disk compatibility, upgrade order,
rollback limits and mixed-version behavior where relevant.

## Verification
Name the happy path, a fault or restart case and the client-visible
acceptance criteria. Explain what evidence would reopen the decision.
```

## Open questions

No decision is recorded here yet. Examples that warrant a record include
WAL replacement or recovery format, retry identity and retention, the
default read mode, storage engine selection, API versioning and ownership
of key ranges across multiple Raft groups.
