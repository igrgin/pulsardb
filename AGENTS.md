# PulsarDB

PulsarDB is a Go database with one Raft group and an in-memory keyspace.

## Engineering priorities

- Aim for production reliability. Check client-visible correctness under load and after faults.
- Label prototypes as experiments. Before adopting an optimization, reproduce the gain
  against a baseline with the same durability and read guarantees. Report experiments
  that change those guarantees separately.
- Breaking API and storage changes are allowed during pre-production. Document their
  impact under the [compatibility policy](CONTRIBUTING.md#compatibility).

## Before changing code

- Use the [component map](docs/development.md#follow-the-code) to trace the affected path.
- Use [disposable clusters](README.md#quick-start). Preserve existing data, even in ignored
  directories. Change only settings under test and record effective values after each restart.
- For schema changes, preserve checked-in protobuf bindings until regeneration is reproducible.

## Correctness targets by change

For database work, review [known limits](README.md#current-limits) and
[test gaps](docs/testing.md#coverage-gaps). Check every correctness property
affected by the change. Compare failures against the original revision.
Fix regressions and report pre-existing violations separately.

- **Raft persistence.** Verify required syncs finish before dependent messages are sent.
  Inject a sync failure and confirm those messages stay unsent.
- **Application.** Apply committed entries in order. Inject a failure and verify the applied
  index stops at the last success. Reads requiring the failed entry must wait or fail.
- **Snapshots.** Compare data, voters, learners and term against the history at the recorded
  index. Exercise both automatic and manual capture.
- **Recovery.** Trace [WAL reconstruction](internal/raft/storage.go), then snapshot restore
  and replay in [`recoverState`](internal/raft/coordinator/apply.go). It calls `replayEntry`,
  bypassing `StateMachine.ApplyReplay`. After restart, verify committed writes survive
  and deleted, superseded and uncommitted values stay absent.
- **Writes.** Acknowledge each caller only after its mutation applies. Expire one caller
  in a shared batch and verify the other caller's reply and stored value independently.
  Treat a timeout after proposal as an unknown outcome.
- **Reads.** During failover, require a fresh result or an explicit error. After catch-up,
  verify exact values and absent keys on every replica allowed to serve reads.

## Verification and delivery

- Select and run [checks by changed path](docs/testing.md#what-ci-runs).
  Verify changed heading links against their destinations.
- For bugs, confirm the regression test runs, fails before the fix and passes afterwards.
- For stateful changes, compare results after reopening with an
  [independent client history](docs/testing.md#evidence-for-stateful-changes).
- Update affected guides. [Report results](CONTRIBUTING.md#show-the-result), skips and risks.
