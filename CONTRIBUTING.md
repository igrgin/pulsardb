# Contributing to PulsarDB

Start with the [quick start](README.md#quick-start) and the
[development guide](docs/development.md). Use disposable node data.

## Scope a change

Describe one observable outcome in an issue. Use a branch such as
`42-preserve-snapshot-membership` and link the issue from the pull request.
Keep changes to the protocol, storage format or consistency defaults
separate from unrelated refactors. For a performance change, specify the
workload, baseline and correctness conditions before collecting numbers.

## Show the result

- Run `make setup`, then `make check`. Format handwritten Go with `make fmt`.
  Include a focused regression for a bug and demonstrate the failure on
  the original revision. Prefer extending a relevant test.
- Use `make verify` for the full local Go suite. For concurrency or lifecycle
  work also run the affected tests with `-race`. The [testing guide](docs/testing.md#what-ci-runs)
  explains how CI selects jobs and how to reproduce them.
- Check what a client observes. For example, after a restart, read back a
  value that was overwritten and confirm a deleted key stays absent.
  Record results for timeouts separately from definite rejections.
- Document changes to configuration, the client contract, persisted data
  and mixed-version behavior. Explain upgrade and rollback requirements.

In the pull request, list the commands and outcomes, the revision tested
and any limitations. Keep logs small and remove sensitive data. If a
check fails intermittently, include the original failure and what changed
between runs. A passing retry leaves the original failure to explain.
