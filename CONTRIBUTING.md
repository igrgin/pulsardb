# Contributing to PulsarDB

For local clusters, follow the [quick start](README.md#quick-start) and
[development guide](docs/development.md). Use disposable node data.

## Scope a change

Describe one observable outcome in an issue. Use a branch such as
`42-preserve-snapshot-membership` and link the issue from the pull request.
Keep changes to the protocol, storage format or consistency defaults
separate from unrelated refactors. For a performance change, specify the
workload, baseline and correctness conditions before collecting numbers.

## Compatibility

PulsarDB currently makes no compatibility commitments across versions.
During pre-production, breaking API and storage format changes are allowed.
Document which clients need updating or whether a new WAL format requires
a fresh data directory. Verify that the new version can reopen its own data.

Once a release promises compatibility, implement and test the migration,
mixed-version operation or rollback paths covered by that promise.

## Show the result

- Run the [checks for your changes](docs/testing.md#what-ci-runs).
- For a bug, demonstrate the regression on the original revision and its
  resolution on the new one. Prefer extending a relevant test.
- For database changes, check what a client observes. After a restart,
  read back an overwritten value and confirm a deleted key stays absent.
  Record results for timeouts separately from definite rejections.
- Describe changes to configuration, client behavior or persisted data
  and any steps needed to use the new version.

In the pull request, list the commands and outcomes, the revision tested
and any limitations. Keep logs small and remove sensitive data. If a
check fails intermittently, include the original failure and what changed
between runs. A passing retry leaves the original failure to explain.
