# Contributing to PulsarDB

For local clusters, follow the [quick start](README.md#quick-start) and
[development guide](docs/development.md). Use disposable node data.

## Scope a change

Describe one observable outcome in an issue. Use a branch such as
`42-preserve-snapshot-membership` and link the issue from the pull request.
Keep changes to the protocol, storage format or consistency defaults
separate from unrelated refactors. For a performance change, specify the
workload, baseline and correctness conditions before collecting numbers.

## Show the result

- Run the [checks for your changes](docs/testing.md#what-ci-runs).
- For a bug, demonstrate the regression on the original revision and its
  resolution on the new one. Prefer extending a relevant test.
- For database changes, check what a client observes. After a restart,
  read back an overwritten value and confirm a deleted key stays absent.
  Record results for timeouts separately from definite rejections.
- Document changes to configuration, the client contract, persisted data
  and mixed-version behavior. Explain upgrade and rollback requirements.

In the pull request, list the commands and outcomes, the revision tested
and any limitations. Keep logs small and remove sensitive data. If a
check fails intermittently, include the original failure and what changed
between runs. A passing retry leaves the original failure to explain.
