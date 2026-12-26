# Testing PulsarDB

Run `make setup` from the module root. The [Makefile](../Makefile) is the
shared entry point for local checks and GitHub Actions.

| Command | What runs |
|---|---|
| `make build` | Compile the server into `bin/pulsardb` |
| `make fmt` | Rewrite handwritten Go files with gofmt, including new files. Exclude vendored and generated protobuf code |
| `make check-fmt` | Report formatting differences without editing the files |
| `make test` | Unit packages under `cmd`, `convert` and `internal` |
| `make check` | Check formatting, build, vet all packages and run unit packages with the race detector |
| `make test-integration` | Run command, Raft and transport integration packages serially, with a 15-minute timeout per package |
| `make verify` | Run `check` and `test-integration`. This is the [CI workflow](../.github/workflows/ci.yml) for PRs and pushes to main |
| `make test-race` | Run all packages serially with the race detector |
| `make test-restart` | Repeat three full-cluster and rapid restart tests three times each |

[Extended tests](../.github/workflows/extended-tests.yml) run the last two
targets as independent jobs on manual dispatch. The integration race suite
has exposed races during peer shutdown. These failures remain visible in
the manual run. A green standard check only covers race detection in unit
packages. The restart tests have the assertion limits described below.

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
| [Snapshot tests](../test/integration/raft/snapshot_test.go) | Force an automatic snapshot, restart all voters, and verify membership and new writes. A manual snapshot uses a different path |

The [cluster helper](../test/integration/helper/test_cluster.go) uses a
snapshot threshold of 1,000 entries. Its `RestartNode` resets join and lease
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
