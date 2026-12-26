# Testing PulsarDB

Choose [checks by changed path](#what-ci-runs). Before running Go checks
on a fresh checkout, run `make setup` from the module root. The
[Makefile](../Makefile) defines the local Go commands used in CI.

| Command | What runs |
|---|---|
| `make build` | Compile the server into `bin/pulsardb` |
| `make fmt` | Rewrite handwritten Go files with gofmt, including new files. Exclude vendored and generated protobuf code |
| `make check-fmt` | Report formatting differences without editing the files |
| `make test` | Unit packages under `cmd`, `convert` and `internal` |
| `make check` | Check formatting, build, vet all packages and run unit packages with the race detector |
| `make test-integration` | Run command, Raft and transport integration packages serially, with a 15-minute timeout per package |
| `make verify` | Run `check` and the full serial integration suite locally |
| `make test-race` | Run all packages serially with the race detector |
| `make test-restart` | Repeat three full-cluster and rapid restart tests three times each |

[Extended tests](../.github/workflows/extended-tests.yml) run the last two
targets as independent jobs on manual dispatch. The integration race suite
has exposed races during peer shutdown. These failures remain visible in
the manual run. A green standard check only covers race detection in unit
packages. The restart tests have the assertion limits described below.

## What CI runs

[CI](../.github/workflows/ci.yml) checks the entire PR diff from its merge
base or the complete range of a push to main. It checks local file links in
Markdown and tests the [selection rules](../.github/scripts/ci.py) first.

| Changed paths | Go checks in CI | Local equivalent |
|---|---|---|
| Only README, AGENTS, CONTRIBUTING, Markdown under `docs/`, documentation images, the PR template or editor metadata | None | Run just the two Python checks below |
| Only `*_test.go` files directly in the command, Raft or transport integration packages | Formatting and the affected packages | Run the package command below for each affected suite |
| Everything else, including shared helpers, configuration, workflows, mixed changes and unavailable diffs | `make check` and all integration packages | Run `make verify` once |

Each selected package runs on a separate Linux runner. This lets packages
run in parallel without competing for the same ports. A new commit cancels
the previous run on that PR. Pushes to main run independently. The final
`verify` check requires successful change detection and all selected jobs.
It accepts a skipped Go matrix only when the selection is explicitly empty.

For one integration package, substitute its path in this command.

```sh
make check-fmt test-integration INTEGRATION_PACKAGES=./test/integration/raft
```

For concurrency or lifecycle changes, also [run the affected tests](#focus-a-run)
with `-race`.

For the documentation and CI selection checks, run these commands from
the root with Python 3. They use the standard library. The link check covers
inline links and images to local files. It skips external URLs and heading
fragments, so verify changed heading links against their destinations.

```sh
python3 .github/scripts/check_links.py
python3 -B -m unittest discover -s .github/scripts
```

## Focus a run

```sh
go test -count=1 -race -run '^TestRequestIDGenerator$' ./internal/raft/ops
go test -count=1 -v -run '^TestBatchBySize$' ./test/integration/command
go test -count=1 -v -run '^TestFullClusterShutdownAndRestart$' ./test/integration/raft
```

Check that the named test actually ran. The integration packages use
temporary state and bind real loopback listeners. Avoid concurrent cluster
suites on one host. The helper chooses ports without reserving them.
Serial package execution reduces collisions but cannot prevent another
process claiming a port. Record the failing bind and address separately
from any race reports.

## Coverage gaps

| Passing check | What still needs to be exercised |
|---|---|
| [TestFullClusterShutdownAndRestart](../test/integration/raft/recovery_test.go) | Missing keys can be logged and skipped. Compare every acknowledged value, deletion and absent key across a full restart |
| [TestConcurrentReads](../test/integration/raft/read_test.go) | Targets the leader. Start reads together on two followers using quorum reads and check both completions |
| [TestFailBatchNoQuorum](../test/integration/command/batching_test.go) | Uses a single-command batch. Put two callers with different deadlines in one proposal and check each result |
| [Snapshot tests](../test/integration/raft/snapshot_test.go) | The helper rebuilds peer addresses on restart. Exercise a stale peer list after adding a voter, transfer leadership and check that all voters remain reachable |

The [cluster helper](../test/integration/helper/test_cluster.go) defaults
to 1,000 entries between snapshots. Set `TestClusterConfig.SnapCount` to
override this interval across restarts. `RestartNode` resets join and lease
flags to false. Verify the effective configuration before treating a restart
as evidence about the default binary. The standard suite has no automated
process-level end-to-end check. Use the [quick start](../README.md#quick-start)
to exercise the compiled server.

## Evidence for stateful changes

1. Record the revision, Go version, effective settings, seed, topology and
   deadlines. Use fresh directories owned by the test.
2. Run an ordinary case, then change one condition. For example, isolate
   a follower across compaction or pause the leader during a write.
3. Record each invocation and completion outside the database. Distinguish
   gRPC failures, command errors, successful operations and unknown outcomes.
   Keep the first mismatch and the node logs around it.
4. After the fault clears, check the client-visible state against that
   history. Include overwritten, deleted and never-written keys. Test a new
   write and check again after a second restart when recovery is affected.
5. Report what the test actually exercised. Stopping a process leaves the OS
   cache intact. It cannot establish power-loss durability.
