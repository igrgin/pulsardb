# Architecture decisions

Write down a choice when its reasoning will be useful later. Examples
include how retries identify an operation, when to sync the WAL or how to
split the keyspace across Raft groups. Keep exploratory ideas in the
experiment notes until there is a decision to record.

Use a short file such as `0001-wal-sync-policy.md`. Link the relevant
issue, [measurements](../benchmarking.md) or [correctness property](../correctness.md)
where they help explain the choice.

```markdown
# Decision title

## What problem are we solving?
Describe the behavior or bottleneck that prompted the work.

## What alternatives did we investigate?
Summarize what we tried and what the evidence showed.

## What did we choose and why?
Explain the trade-off we accepted and the conditions it depends on.

## What would make us reconsider?
Name a workload, failure case or measurement that would change the decision.
```
