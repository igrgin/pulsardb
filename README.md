# PulsarDB

PulsarDB is a distributed key-value database written in Go. One Raft group
replicates the entire in-memory keyspace.

PulsarDB began as a thesis project. Our goal is to make it production-ready
by scaling throughput, reducing latency and preserving correctness through
restarts, network faults and leader changes.

> [!WARNING]
> **PulsarDB is not ready for production. Use disposable data.**
>
> Restart and snapshot scenarios have exposed lost writes and stale state.
> The default read mode can return stale values after a leader pause.
> See [current limits](#current-limits) before running experiments.

![PulsarDB architecture](docs/images/pulsardb-architecture-v2.png)

Follow a request through the [architecture](docs/architecture.md), then
check the [correctness properties](docs/correctness.md) it depends on.
Use the [benchmarking guide](docs/benchmarking.md) to compare experiments.
Record [architectural decisions](docs/architecture.md#architectural-decisions)
with the evidence behind them.

## Features

- Distributed key-value API with `SET`, `GET`, and `DELETE` commands.
- Separate gRPC services for clients and Raft peers, plus Prometheus metrics.
- Leader-side write batching and replication with `go.etcd.io/raft/v3`.
- Local reads after a Raft read barrier, with lease and quorum modes.
- A write-ahead log (WAL), snapshots, learner joins and voter promotion.

## Quick start

Use Go 1.27.5 or later, Make, a C compiler for race detection and a Bash shell.
Install [grpcurl](https://github.com/fullstorydev/grpcurl) for the client examples.
Run the following from the repository root in one shell.

```bash
make setup
make check
```

With ports 50051–50060 and 9090–9094 free, start five nodes in a fresh
directory. Each node uses its own data directory within it.

```bash
root=$PWD
run=$(mktemp -d)
mkdir -p "$run/internal/static"
cp internal/static/application{,-local[1-5]}.yml "$run/internal/static/"
pids=()
for id in 1 2 3 4 5; do
  (cd "$run" && APP_PROFILE="local$id" exec "$root/bin/pulsardb") >"$run/$id.log" 2>&1 &
  pids+=("$!")
done
echo "Cluster files are in $run"
```

After a few seconds, run `grep 'Database Ready' "$run"/*.log`. Look for
five ready nodes and the elected `leader_id`. If a node fails to start,
check its log and the [troubleshooting guide](docs/development.md#troubleshooting).

| Leader ID | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|
| Client port | 50051 | 50053 | 50055 | 50057 | 50059 |

### Try the client API

Set `port` to the leader's **client** port. This example assumes node 2.
Use a fresh event ID for each call. Check both the gRPC status and the
response body. A successful RPC can carry a command error.

```bash
port=50053
command_event() {
  grpcurl -plaintext -max-time 5 -import-path internal/transport/protos \
    -proto command_events.proto -d "$1" "127.0.0.1:$port" \
    events.CommandEventClientService/ProcessCommandEvent
}
command_event '{"eventId":1001,"type":"SET","key":"demo","value":{"stringValue":"hello"}}'
command_event '{"eventId":1002,"type":"GET","key":"demo"}'
command_event '{"eventId":1003,"type":"DELETE","key":"demo"}'
command_event '{"eventId":1004,"type":"GET","key":"demo"}'
```

Expect two successful mutations, `hello` on the first read and a gRPC
`NotFound` error on the last read. A `SET` requires one typed value
(string, integer, double, boolean or bytes). Omitting `value` or sending
`"value": {}` returns `InvalidArgument`. Explicit values such as
`"value": {"boolValue": false}` are valid. Omit the value for other
operations. See the [protobuf schema](internal/transport/protos/command_events.proto).

### Stop the cluster

In the same shell, stop only the processes you launched. The logs and data
remain under `$run` for inspection. Use a fresh directory for a new run.

```bash
kill -TERM "${pids[@]}"
wait "${pids[@]}"
```

## Current limits

- **Write outcomes.** A proposal can outlive its caller. An expired request
  can also fail other writes in the same batch. Reused event IDs can route a
  reply to the wrong caller. Retries have no durable deduplication.
- **Reads.** The default lease depends on timing. Two followers using quorum
  reads can also interfere with each other's requests. Neither mode repairs
  incorrect local data after recovery.
- **Durability.** A node can report progress beyond the state it restored.
  WAL replay can expose superseded writes. Keep an independent record of
  expected results.
- **Older snapshots.** Check the `voters` list in the `replayed WAL` log
  against the last committed membership. Older snapshots can contain an
  empty list (`voters=[]`) or a stale set of voters. A follower that installed
  an older snapshot from a restarted leader may also be missing later writes
  even when applied indexes match. Check each replica against the client
  history. Upgrading alone cannot repair incorrect data or membership.
  Stop the affected node and preserve its data directory. For disposable
  tests, start a new cluster in fresh directories. For data you need to keep,
  restore from a verified backup and check membership and values before
  resuming traffic. Starting fresh creates an empty database.

## Development

Start with the [development guide](docs/development.md) for configuration,
source locations and diagnostics. Run `make verify` for the
[standard checks](docs/testing.md). Read [Contributing](CONTRIBUTING.md)
before submitting a change.

The [thesis comparison with etcd](docs/benchmark-comparison.md) preserves
measurements from one three-node deployment using lease reads. Its results
do not establish the performance of this revision or of quorum reads.
