# What can a PulsarDB client rely on?

Use PulsarDB with disposable data. A successful response, matching indexes
and a healthy metrics endpoint together can still hide a recovery error.
This document separates the desired contract from behavior observed at
[516a86a](https://github.com/igrgin/pulsardb/tree/516a86ad6523554a2d786cab01a97282555fe4ec).
The [architecture guide](architecture.md) explains the paths involved.

## Failure model

Assume a single Raft group, non-malicious replicas and a client that
records invocations, deadlines, responses and returned values independently.
Messages can be delayed, dropped or reordered. A node can pause, crash or
restart from its own disk. Test a clean shutdown separately from a crash.

- **Safety** means a successful result agrees with the committed history,
  even during a partition. If a node cannot establish its state, the target
  is to refuse service or recover from a verified source.
- **Progress** needs a communicating majority of the voting configuration,
  timely scheduling and usable storage. Isolated replicas may time out.
  Once communication resumes, check for successful new work.
- **Storage faults** such as missing or corrupt snapshots require separate
  detection tests. The observations below do not establish power-loss
  durability, tolerance of arbitrary data loss or Byzantine fault tolerance.

A **known violation** has a counterexample. An **unsupported** property
has no such contract today. The observations below come from targeted
experiments at the linked revision, including controlled component tests
and separate server processes. The original probes are outside this
repository. The named checks are existing, partial coverage. The additional
scenarios describe what a repair must demonstrate.

## Recovery and membership

| Target | Evidence | Check a repair |
|---|---|---|
| Acknowledged mutations survive restart | **Known violation.** A recovered follower served 60 of 100 expected values at the leader's applied index. | Keep one follower offline across a snapshot and 40 later writes. Restart a snapshot source, bring the follower back, then compare every key through quorum reads. Repeat after a new write and another restart. |
| Superseded, uncommitted writes stay invisible | **Known violation.** Three absent keys reappeared on a former leader after restart. A physical WAL can contain multiple terms for one logical index. | Isolate a leader before its proposals commit. Let a majority elect a successor and replace the suffix. Heal and confirm the replacement before reopening the old leader twice. Verify both the surviving keys and the absence of the discarded keys. |
| A snapshot describes its exact index, term and membership | **Known violation.** An image from index 24 was advertised at commit 34. The missing tail explains the 60-of-100 result above. | Save a manual image, append more entries and restart. Compare the image with an independent model at its advertised index. Verify a lagging peer applies each later entry exactly once. |
| Automatic snapshots preserve voters | **Known violation.** With 12 acknowledged writes and an interval of 10, a single node restored zero voters. The interval-100 control restarted. | Run the [binary example](#exercise-automatic-snapshots) below. Also verify a full multi-node restart with learners and voters. |
| A failed restore or apply cannot advance visible progress | **Known violation.** A damaged snapshot left 35 expected keys missing at an apparently current index. Apply errors can also be logged and skipped. | Corrupt a copy of the snapshot or inject a decode error. Require startup refusal or a verified rebuild. Check that the node cannot serve an empty store as current. |
| Runtime membership survives restart | **Known violation.** A restarted peer lacked a joined voter's address. After leadership transfer, reconciliation removed the voter. | Add and promote a learner, restart an original voter, transfer leadership to it and exercise reconciliation. Check membership, addresses and replication. |

See [storage replay](../internal/raft/storage.go), [snapshot capture](../internal/raft/coordinator/snapshot.go)
and [application recovery](../internal/raft/coordinator/apply.go). Run the
following from the repository root with Go 1.25 and free loopback ports.

```sh
go test -count=1 -v -run '^(TestRecoveryFromWALOnly|TestFullClusterShutdownAndRestart|TestFollowerCatchUpViaSnapshot|TestConfStatePersistsAcrossRestart)$' ./test/integration/raft
```

[The restart test](../test/integration/raft/recovery_test.go) can log
missing keys and continue. [Manual snapshots](../test/integration/raft/snapshot_test.go)
supply membership explicitly. A passing run cannot clear the automatic
capture or suffix replacement cases.

### Exercise automatic snapshots

With Bash and grpcurl, start a disposable **single voter** on unused
loopback ports 50051 and 50052. Run each block in the same shell from
the repository root. Start a fresh directory for each interval.

```bash
interval=10
run=$(mktemp -d)
go build -o "$run/pulsardb" ./cmd
mkdir -p "$run/internal/static"
cp internal/static/application.yml "$run/internal/static/"
cat > "$run/internal/static/application-probe.yml" <<EOF
app:
  quorum-wait-time: 5
metrics:
  enabled: false
transport:
  client-port: 50051
  raft-port: 50052
raft:
  node-id: 1
  raft-peers: {}
  storage-dir: data
  snap-count: $interval
EOF
start_probe() {
  (cd "$run" && APP_PROFILE=probe exec ./pulsardb) >"$run/$1.log" 2>&1 &
  pid=$!
}
probe_rpc() {
  grpcurl -plaintext -max-time 5 -import-path internal/transport/protos \
    -proto command_events.proto -d "$1" 127.0.0.1:50051 \
    events.CommandEventClientService/ProcessCommandEvent
}
start_probe first
```

After `grep 'Database Ready' "$run/first.log"` succeeds, write the same
key twelve times. Confirm all twelve responses report success and the
read returns `value-12` before restarting.

```bash
for i in {1..12}; do
  probe_rpc "{\"eventId\":$i,\"type\":\"SET\",\"key\":\"k\",\"value\":{\"stringValue\":\"value-$i\"}}"
done
probe_rpc '{"eventId":13,"type":"GET","key":"k"}'
kill -TERM "$pid"
wait "$pid"
start_probe second
```

Allow the five-second startup window, then inspect the second log.

```bash
grep -E 'replayed WAL|Database Ready|Failed to achieve' "$run/second.log"
if grep -q 'Database Ready' "$run/second.log"; then
  probe_rpc '{"eventId":14,"type":"GET","key":"k"}'
  kill -TERM "$pid"
fi
wait "$pid"
```

At the baseline, the log showed `voters=[]` and a quorum timeout despite
exit status zero. Repeat from the first block with `interval=100`. The
control elected a leader and returned `value-12`. The target is a successful
read in both runs. These short intervals accelerate the experiment. The
shipped threshold is 30,000 entries.

## Write outcomes and retries

A client must check both gRPC status and the response's `success` and
`error` fields. A deadline after proposal leaves the outcome **unknown**.
A later read can help inspect the history, but a value alone cannot identify
which caller wrote it. Use distinct event IDs across clients.

| Target | Evidence | Check a repair |
|---|---|---|
| Callers in a batch receive independent outcomes | **Known violation.** With a controlled 150 ms proposal delay, a 70 ms caller caused its 2 s neighbour to receive gRPC OK with a `NO_QUORUM` payload. Delaying application instead let both writes take effect. | Put both callers in one proposal. Vary admission and application delays separately. Check each response and final value. A genuine proposal failure may affect every member. |
| Only the right caller receives an acknowledgement | **Known violation.** Two writers used ID 7. The applied writer timed out while the other received success. Successful callbacks also leave pending entries behind. | Overlap two clients and vary completion order. Correlate each reply with its own operation, including late callbacks. Check the pending map returns to baseline after success, timeout and shutdown. |
| Retried mutations are deduplicated | **Unsupported.** Repeating a SET after a later DELETE can recreate the key. An event ID routes replies and has no durable result history. | Lose the first reply, issue a later mutation, then repeat the original request after failover and restart. Define identity, retention and conflicting reuse before promising deduplication. |

See [proposal deadlines](../internal/command/batcher.go) and
[reply tracking](../internal/command/processor.go). These tests exercise
batch triggering, quorum loss and ordinary concurrency. The
[quorum-loss case](../test/integration/command/batching_test.go) uses a
batch size of one and cannot demonstrate isolation between callers.

```sh
go test -count=1 -v -run '^(TestBatchBySize|TestFailBatchNoQuorum|TestCmdService_ConcurrentWritesDifferentKeys|TestCmdService_DeleteThenRecreate)$' ./test/integration/command
```

## Read freshness and progress

| Target | Evidence | Check a repair |
|---|---|---|
| Quorum reads progress independently | **Known violation.** Two followers can forward the same `read-1` context. In a three-node test, 60 sequential reads succeeded. With aligned concurrent reads, 29 of 60 timed out at 600 ms. | Disable lease reads on all nodes. Synchronize two follower GETs of a known value. Check both responses, then restart a follower and repeat with a delayed old response. |
| A paused leader never serves stale data | **Unsupported under unbounded pauses in lease mode.** After a new leader acknowledged a replacement, a resumed former leader returned the old value in 15 of 15 trials. Quorum reads timed out in that schedule. | Pause the leader past a new election, overwrite a known key, then resume it. Require a fresh result or explicit failure on the old leader and a successful current read on the new one. Check eventual recovery separately. |

[Read contexts](../internal/raft/ops/readindex.go) are generated per
coordinator. [Concurrent reads](../test/integration/raft/read_test.go)
exercise the leader. The following cases also check follower routing,
but do not force the two-follower collision or the pause schedule.

```sh
go test -p 1 -count=1 -v -run '^(TestConcurrentReads|TestCmdService_ReadFromFollower_IsLeasedBasedTrue|TestCmdService_ReadFromFollower_IsLeasedBasedFalse)$' ./test/integration/command ./test/integration/raft
```

## Other limits to test before deployment

- An empty SET value wrapper can pass validation without a selected type
  and prevent snapshot creation. Check valid zero, false and empty values
  separately from an absent variant.
- Ten roughly 600 KB writes in a single entry stalled replication, including
  a later small write. A roughly 6 MB snapshot also failed to reach a
  returning node. Check serialized peer message sizes independently of
  individual client requests and verify progress after a rejection.
- Exercise shutdown with queued peer sends and pending reads under the race
  detector. A canceled read must not be interpreted as a valid barrier.
