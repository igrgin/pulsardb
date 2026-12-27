# Development

## Build and run

Use Go 1.27.5 or later, Make, a C compiler and a writable Go cache.
Both CI workflows select the version declared in [go.mod](../go.mod).
The race detector needs cgo. On a fresh checkout,
`make setup` checks the toolchain and downloads and verifies Go modules.
`make build` produces `bin/pulsardb`. The generated protobuf bindings are
checked in. Building does not require protoc.

Follow the [five-node quick start](../README.md#quick-start) for a disposable
cluster. The binary resolves configuration and relative storage paths
from its **working directory**. Running it from the checkout with a local
profile can reopen existing data under `internal/node-storage/`.
Use the temporary directory from the quick start to inspect or reopen
an experiment. Keep each node's profile and data together. Never run two
processes against one directory.

## Configuration

The [loader](../internal/configuration/loader.go) expands environment
variables in [application.yml](../internal/static/application.yml), then
overlays `application-<APP_PROFILE>.yml` when present. The base file requires
`APP_PROFILE`. An unknown profile can leave the node with only base settings.
Check the logged node ID and addresses before sending traffic.

| Profile | Node | Client gRPC | Peer gRPC | Metrics HTTP | Data relative to the working directory |
|---|---:|---:|---:|---:|---|
| `local1` | 1 | 50051 | 50052 | 9090 | `internal/node-storage/local1` |
| `local2` | 2 | 50053 | 50054 | 9091 | `internal/node-storage/local2` |
| `local3` | 3 | 50055 | 50056 | 9092 | `internal/node-storage/local3` |
| `local4` | 4 | 50057 | 50058 | 9093 | `internal/node-storage/local4` |
| `local5` | 5 | 50059 | 50060 | 9094 | `internal/node-storage/local5` |

The local profiles use loopback and plaintext gRPC. To change the topology,
edit the copies in the temporary directory. Update all peer maps along
with node IDs, ports and paths. Keep the originals for comparison.

| Base setting | Default | Effect |
|---|---|---|
| `app.quorum-wait-time` | 30 seconds | Startup window for the quorum check |
| `command.batch-size`, `command.batch-max-wait` | 35, 20 ms | Count and timer triggers for writes |
| `raft.lease-based-read` | true | Limits reads to the leader and uses lease timing. Set false on every node to exercise quorum reads |
| `raft.timeout` | 10 seconds | Peer RPC timeout and the maximum wait for a quorum read index when the client supplies no deadline |
| `raft.snap-count` | 30,000 | Automatic snapshot threshold in Raft entries. A batch can hold many commands |
| `raft.wal.no-sync` | true | Suppresses per-write WAL sync. The Ready path still requests explicit sync when required |

## Follow the code

| Question | Starting point |
|---|---|
| When can a client connect? | [Process wiring](../cmd/main.go) and [listeners](../internal/transport/server.go) |
| What does a client error mean? | [gRPC status mapping](../internal/transport/handler/command.go), [validation and routing](../internal/command/processor.go) |
| When is a write proposed? | [Batcher](../internal/command/batcher.go), [coordinator](../internal/raft/coordinator/coordinator.go) |
| When can a read run? | [ReadIndex waiters](../internal/raft/coordinator/propose.go) and [application](../internal/raft/coordinator/apply.go) |
| Where does a value live? | [State machine](../internal/statemachine/statemachine.go), [in-memory store](../internal/storage/store.go), [conversion helpers](../convert/) |
| When are entries persisted and applied? | [Ready loop](../internal/raft/coordinator/loop.go) and [Raft storage](../internal/raft/storage.go) |
| What survives a restart? | [Snapshot capture](../internal/raft/coordinator/snapshot.go), [WAL reconstruction](../internal/raft/storage.go) and [coordinator recovery](../internal/raft/coordinator/apply.go) |
| How does a new peer catch up after failover? | [Snapshot transfer](../internal/raft/coordinator/snapshot_transfer.go) and [installation](../internal/raft/coordinator/apply.go) |

## Troubleshooting

- **No client listener.** Inspect the node logs for bind errors, missing
  profiles and `Failed to achieve Raft quorum`. Start all five profiles
  together. A startup timeout can return exit status zero. Look for
  `Database Ready` and confirm a client operation succeeds.
- **Metrics work but commands fail.** Try `curl -fsS http://127.0.0.1:9090/metrics`.
  The metrics server starts before the client service. Its `/health`
  endpoint returns `OK` independently of leadership or quorum.
- **Wrong node.** `FailedPrecondition` can carry `NotLeaderDetails`.
  Match the leader ID to its client port. Leadership can change after the
  startup log. If a write timed out, establish its outcome before retrying.
- **Waiting for quorum after snapshot.** A multi-voter leader in lease
  mode can return `Unavailable` during manual capture, a membership
  change or capture for a newly admitted peer. A forwarded read can time out.
  Retry the GET on the current leader once a voting majority responds to
  heartbeats. See [snapshots and restart](architecture.md#snapshots-and-restart).
- **Unexpected command errors.** Capture the request ID, key, gRPC status
  and response fields. Enable `app.log-level: debug` in the temporary YAML
  before starting nodes. Use synthetic values and inspect logs before sharing.
- **Integration-only failures.** The [test helper](../test/integration/helper/test_cluster.go)
  constructs services directly and supplies its own settings. Compare them
  with the binary configuration and see [testing](testing.md).
