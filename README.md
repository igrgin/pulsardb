# PulsarDB

PulsarDB is a Go-based distributed in-memory key-value database built around Raft consensus. It exposes a small gRPC
command API, replicates writes through an `etcd/raft`-backed coordination layer, keeps command execution deterministic
through a replicated state machine, and persists consensus state through a write-ahead log and snapshots.

The project is primarily an educational and experimental implementation of a Raft-based distributed database. It focuses
on consistency, replication, leader/follower behavior, batching, linearizable reads, and operational visibility through
Prometheus metrics.

![PulsarDB architecture](docs/images/pulsardb-architecture-v2.png)

Follow a request through the [architecture](docs/architecture.md), then
check the [correctness properties](docs/correctness.md) it depends on.
Use the [benchmarking guide](docs/benchmarking.md) to compare experiments.
Record [architectural decisions](docs/architecture.md#architectural-decisions)
with the evidence behind them.

## Features

- Distributed key-value API with `SET`, `GET`, and `DELETE` commands.
- gRPC client transport for external requests and gRPC Raft transport for node-to-node consensus messages.
- Raft replication using `go.etcd.io/raft/v3`.
- Command batching for write throughput, controlled by maximum batch size and maximum wait time.
- Linearizable reads through the Raft `ReadIndex` path, with lease-based reads configurable in the Raft settings.
- In-memory state machine for applied key-value data.
- WAL and snapshot persistence for Raft state recovery.
- Leader/follower behavior with explicit error paths for non-leader, missing key, invalid request, timeout, quorum, and
  shutdown cases.
- Cluster membership support for node join and learner promotion paths.
- Prometheus metrics for commands, Raft activity, batching, storage, snapshots, and transport behavior.

## System Model

A PulsarDB cluster is made of one process per node. Each node starts:

- a client-facing gRPC server for command requests,
- an internal gRPC Raft transport server for peer-to-peer consensus messages,
- a Raft coordinator around `go.etcd.io/raft/v3`,
- an in-memory key-value store,
- a deterministic state machine that applies committed write commands,
- a storage layer for Raft WAL records and application snapshots,
- an optional Prometheus metrics server.

Clients interact only with the command API. Nodes communicate with each other through the Raft transport API. The
command layer routes reads and writes differently: writes are batched and replicated through Raft, while reads first
establish a safe read index and then read from the local in-memory store.

## Repository Layout

| Path                      | Purpose                                                                                                               |
|---------------------------|-----------------------------------------------------------------------------------------------------------------------|
| `cmd/`                    | Application entrypoint. Loads configuration, wires services, starts transport, Raft, command processing, and metrics. |
| `convert/`                | Conversion helpers between domain values and generated protobuf values.                                               |
| `internal/command/`       | Command validation, read/write routing, batching, pending response tracking, and applied-command callbacks.           |
| `internal/configuration/` | YAML configuration loading, environment expansion, and typed configuration access.                                    |
| `internal/domain/`        | Core interfaces used between the command, storage, and consensus layers.                                              |
| `internal/metrics/`       | Prometheus metrics definitions, server, and gRPC interceptor support.                                                 |
| `internal/raft/`          | Raft node setup, storage, client helpers, coordinator, snapshots, read index, and membership operations.              |
| `internal/statemachine/`  | Deterministic application of committed commands to the key-value store.                                               |
| `internal/storage/`       | Concurrent in-memory key-value storage and snapshot conversion.                                                       |
| `internal/transport/`     | gRPC servers, handlers, protobuf definitions, and generated command/Raft transport code.                              |
| `internal/static/`        | Base and profile-specific YAML configuration files.                                                                   |
| `test/integration/`       | Integration coverage for commands, Raft behavior, transport, recovery, snapshots, failover, and batching.             |

## Developer Map

| Concept                          | Primary Files                                                                                                      |
|----------------------------------|--------------------------------------------------------------------------------------------------------------------|
| Process wiring                   | `cmd/main.go`                                                                                                      |
| Client command API               | `internal/transport/protos/command_events.proto`, `internal/transport/handler/command.go`                          |
| Command validation and routing   | `internal/command/processor.go`                                                                                    |
| Write batching                   | `internal/command/batcher.go`                                                                                      |
| Raft lifecycle and configuration | `internal/raft/config.go`, `internal/raft/node.go`                                                                 |
| Coordinator event loop           | `internal/raft/coordinator/coordinator.go`, `internal/raft/coordinator/loop.go`                                    |
| Read index handling              | `internal/raft/coordinator/propose.go`                                                                             |
| Applying committed entries       | `internal/raft/coordinator/apply.go`, `internal/statemachine/statemachine.go`                                      |
| WAL and snapshot storage         | `internal/raft/storage.go`, `internal/raft/coordinator/snapshot.go`                                                |
| Membership changes               | `internal/raft/coordinator/coordinator.go`, `internal/raft/coordinator/loop.go`, `internal/raft/ops/confchange.go` |
| Metrics                          | `internal/metrics/metrics.go`, `internal/metrics/server.go`                                                        |

## Client API

The client-facing gRPC service is defined in `internal/transport/protos/command_events.proto`.

```proto
service CommandEventClientService {
  rpc ProcessCommandEvent(CommandEventRequest) returns (CommandEventResponse);
}
```

Each request includes:

- `event_id`: caller-provided command identifier used to correlate applied writes with pending responses.
- `type`: one of `SET`, `GET`, or `DELETE`.
- `key`: key to read, write, or delete.
- `value`: required for `SET`, rejected for `GET` and `DELETE`.

Values support string, integer, double, boolean, and bytes variants.

The protobuf response type includes an optional `CommandError`, but not every failure is returned as a normal protobuf
response. The gRPC handler maps validation failures, missing keys, and non-leader responses to gRPC status errors with
typed details where applicable. Context timeout, cancellation, shutdown, and unexpected internal failures are returned
as gRPC status errors.

## Command Flow

![PulsarDB command flows](docs/images/command-flows.png)

### Writes: `SET` and `DELETE`

Writes must be handled by the current Raft leader.

1. The gRPC handler receives a `CommandEventRequest` and passes it to the command processor.
2. The processor validates the request and checks whether the local node knows a leader and is the leader.
3. The batcher queues the write until either `command.batch-size` is reached or `command.batch-max-wait` expires.
4. The batcher serializes the queued commands as `BatchedCommands`, registers pending response channels by `event_id`,
   and proposes the batch to Raft.
5. The Raft coordinator persists the ready state, sends peer messages, applies committed entries, and advances the Raft
   node.
6. The state machine applies each committed `SET` or `DELETE` to the in-memory store.
7. The state machine notifies the command processor, which resolves the pending response for the original request.

Followers do not apply client writes locally. If a write reaches a follower, the command handler returns a non-leader
gRPC error with leader details when the leader is known.

### Reads: `GET`

Reads do not enter the write batcher and do not mutate the replicated state machine.

1. The command processor validates the request.
2. The processor asks the Raft coordinator for a read index.
3. With lease-based reads enabled, only the leader serves the read path. With safe reads, the coordinator uses Raft's
   safe read-index path.
4. The coordinator waits until the local applied index is at least the read index.
5. The processor reads the key from local in-memory storage and returns the value or a key-not-found error.

This keeps the read path linearizable without appending a read command to the Raft log.

## Batching

Only write commands are batched. The batcher is configured by:

- `command.batch-size`: maximum commands per proposal,
- `command.batch-max-wait`: maximum time the first queued command waits before timeout flush,
- `command.cleanup-tick-interval`: interval for removing requests whose contexts expired before flush.

When a batch flushes, PulsarDB proposes one protobuf-encoded `BatchedCommands` payload. On apply, the state machine
executes the commands in order and emits one callback per `event_id`, allowing each client request to receive its own
response even though consensus replicated the batch as a single Raft entry.

## Consistency

PulsarDB relies on Raft for write ordering and commitment. Committed write entries are applied in log order on every
node. `GET` requests use Raft `ReadIndex` before reading local state, and the coordinator waits until the local state
machine has applied through the returned index.

`raft.lease-based-read` controls the underlying etcd/raft read-only option:

- `true`: use `ReadOnlyLeaseBased`; reads are served by the leader when its lease is valid.
- `false`: use `ReadOnlySafe`; reads use the quorum-confirmed safe read path.

`raft.check-quorum` and `raft.pre-vote` are exposed in configuration. Lease-based reads force quorum checking on in the
Raft config.

## Persistence and Recovery

The Raft storage layer writes record-typed WAL entries for Raft log entries, hard state, snapshots, and configuration
state. Snapshot data is stored separately under the node's storage directory.

On restart:

1. The storage layer replays WAL records into etcd/raft memory storage.
2. The coordinator restores application state from the latest snapshot data when present.
3. The coordinator replays committed entries after the snapshot index into the key-value store.
4. The Raft node restarts from the recovered hard state, log entries, snapshot metadata, and configuration state.

Snapshots are triggered after `raft.snap-count` applied entries. A snapshot serializes the in-memory key-value data,
stores the Raft snapshot metadata, and compacts older Raft log entries when possible.

## Membership

![PulsarDB membership flow](docs/images/membership-flow.png)

PulsarDB supports both configured peers and runtime join flow.

- Static local profiles list peer Raft addresses under `raft.raft-peers`.
- A node with `raft.join: true` starts as a joining node and periodically asks known peers to join the cluster.
- The leader handles join requests by proposing the new node as a learner.
- Learners receive replicated entries and snapshots until they are close enough to the leader's committed index.
- The leader periodically checks learner progress and promotes ready learners to voters.
- After startup, the leader can reconcile configured peers by proposing missing configured peers as learners and
  removing peers no longer present in configuration.

## Configuration

Configuration starts from `internal/static/application.yml`. The loader then applies
`internal/static/application-<profile>.yml` when `APP_PROFILE` is set.

Important groups:

- `app`: profile, log level, advertised IP, and quorum wait timeout.
- `transport`: TCP address plus client and Raft transport ports.
- `command`: batch size, maximum batch wait, and cleanup interval.
- `raft`: node ID, peer addresses, storage directory, tick timing, snapshot threshold, queue sizes, learner promotion
  settings, read mode, quorum checking, pre-vote, and etcd/raft settings.
- `metrics`: Prometheus metrics server address and port.

The local profiles define five nodes:

| Profile  | Node ID | Client Port | Raft Port | Metrics Port | Storage Directory              |
|----------|--------:|------------:|----------:|-------------:|--------------------------------|
| `local1` |       1 |       50051 |     50052 |         9090 | `internal/node-storage/local1` |
| `local2` |       2 |       50053 |     50054 |         9091 | `internal/node-storage/local2` |
| `local3` |       3 |       50055 |     50056 |         9092 | `internal/node-storage/local3` |
| `local4` |       4 |       50057 |     50058 |         9093 | `internal/node-storage/local4` |
| `local5` |       5 |       50059 |     50060 |         9094 | `internal/node-storage/local5` |

## Running Locally

Use Go `1.25`, as declared in `go.mod`.

Start one process per node. For the predefined five-node local configuration, open separate terminals and run:

```sh
APP_PROFILE=local1 go run ./cmd
APP_PROFILE=local2 go run ./cmd
APP_PROFILE=local3 go run ./cmd
APP_PROFILE=local4 go run ./cmd
APP_PROFILE=local5 go run ./cmd
```

Each node starts:

- a Raft transport server on its configured Raft port,
- a client gRPC server on its configured client port,
- a Prometheus metrics server when metrics are enabled.

Clients should send requests to the leader's client port. If a write reaches a follower, the command layer reports
leader information through the non-leader error path rather than silently applying the write locally.

## Terminal requests with grpcurl

Install `grpcurl` before making requests from the terminal. you can find it at https://github.com/fullstorydev/grpcurl.

The examples below target local node 2 on its client gRPC port, `127.0.0.1:50053`.

```bash
# SET
grpcurl -plaintext \
  -import-path internal/transport/protos \
  -proto command_events.proto \
  -d '{"eventId":1001,"type":"SET","key":"demo-key","value":{"stringValue":"hello from node 2"}}' \
  127.0.0.1:50053 \
  events.CommandEventClientService/ProcessCommandEvent

# GET
grpcurl -plaintext \
  -import-path internal/transport/protos \
  -proto command_events.proto \
  -d '{"eventId":1002,"type":"GET","key":"demo-key"}' \
  127.0.0.1:50053 \
  events.CommandEventClientService/ProcessCommandEvent

# DELETE
grpcurl -plaintext \
  -import-path internal/transport/protos \
  -proto command_events.proto \
  -d '{"eventId":1003,"type":"DELETE","key":"demo-key"}' \
  127.0.0.1:50053 \
  events.CommandEventClientService/ProcessCommandEvent
```

Writes must go to the current Raft leader. If node 2 is not the leader, send the same request to the leader's client
port.

## Testing

Run the full suite with a writable Go build cache:

```sh
GOCACHE=/tmp/pulsardb-go-build-cache go test ./...
```

Unit tests that do not bind network ports can run in restricted environments. The integration tests create local TCP
listeners for multi-node clusters and transport checks, so they require permission to bind loopback ports.

## Benchmark Notes

The benchmark comparison with etcd is documented in [docs/benchmark-comparison.md](docs/benchmark-comparison.md). In
short, the benchmark results show that etcd performs better in the moderate 50/50 mixed workload, while PulsarDB
performs better in the high-concurrency mixed workload and the read-only workload under the tested environment.
