# Working on PulsarDB

PulsarDB is an experimental Go database. One Raft group replicates an
in-memory keyspace. Treat acknowledged writes, order, membership and
recovery as client-visible behavior.

## Find the owner

- Start at [main](cmd/main.go) for startup, readiness and shutdown.
- Follow the [client API](internal/transport/protos/command_events.proto)
  through the [handler](internal/transport/handler/command.go) into
  [command processing](internal/command/processor.go) and
  [batching](internal/command/batcher.go).
- Start with the [Ready loop](internal/raft/coordinator/loop.go) for
  persistence, message ordering, read barriers and application.
- Compare [Raft storage](internal/raft/storage.go) with the
  [state machine](internal/statemachine/statemachine.go) for restart work.
  Check live apply, replay and snapshot restore separately.
- See [development](docs/development.md) for node configuration,
  diagnostics and the difference between production and test wiring.

## Work safely

- Use the [quick start](README.md#quick-start) or a test-owned temporary
  directory. Preserve existing node data, including ignored directories.
- Keep generated protobuf files intact. The repository has no pinned
  regeneration procedure yet. Account for both wire and disk compatibility
  before changing a schema, snapshot, WAL record or replay rule.
- Keep runtime defaults unchanged in experiments unless the default is
  the subject of the change. Record effective values on every restart.

## Correctness targets

These are requirements to test. The [current limits](README.md#current-limits)
and [coverage gaps](docs/testing.md#coverage-gaps) include known violations.

- Persist Raft state in the required order. Preserve required syncs before
  sending dependent messages. Proposal acceptance alone cannot justify a
  successful mutation response.
- Apply committed commands in order. Never advance the applied index past
  an operation that failed to apply.
- Match snapshot data, membership, term and index at the same point in
  history. Exclude superseded and uncommitted entries during recovery.
- Associate each result with the correct caller. Keep one caller's timeout
  from deciding a neighbour's outcome. A timeout can leave a write in doubt.
- Test read freshness across leadership changes and follower catch-up.
  An index comparison alone cannot establish that the data is correct.

## Verify the change

1. Run `make setup` on a fresh checkout. Use `make build` for the binary
   and `make fmt` to format handwritten Go.
2. Reproduce the affected path and its nearest failure case. For a bug,
   demonstrate the regression before the fix and rerun it afterwards.
3. Run `make check` for formatting, build, vet and race-enabled unit tests.
   Run `make verify` for the additional serial integration suite. See
   [testing](docs/testing.md) for focused and extended runs.
4. Derive expected state from an independent client history. Check values,
   absent and deleted keys, and subsequent writes after reopening.
5. Update the relevant guide when behavior or a command changes. Report the
   revision, commands, observed results, skipped checks and residual risk.
   Follow [Contributing](CONTRIBUTING.md) when preparing a pull request.
