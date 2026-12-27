# PulsarDB correctness

What should a client observe after a write, a leader change or a restart?
Use these properties to evaluate changes to the [current design](architecture.md).
For example, two replicas can report the same applied index and still return
different values. Check the values against an independent history of requests
and replies.

| Property | Status | Expected behavior |
|---|---|---|
| [Deterministic application](#state-machine) | Partially verified | Applying the same committed commands in order produces the same typed values and deletions. |
| [Durability](#durability) | Known violation | After a failure covered by the write guarantee, the recovered state reflects every acknowledged mutation in order. |
| [Snapshot consistency](#recovery-and-membership) | Partially verified | The image, index, term and membership describe the same point in history. |
| [WAL replay](#recovery-and-membership) | Known violation | Replay applies the committed suffix after the snapshot in order, excluding discarded and uncommitted entries. |
| [Recovery integrity](#recovery-and-membership) | Known violation | A replica never serves partial state or advances its applied index past a failed entry. |
| [Automatic snapshot membership](#recovery-and-membership) | Partially verified | Restart preserves voters and learners. Only a voting majority can elect a leader and commit new writes. |
| [Runtime membership](#recovery-and-membership) | Known violation | After a restart, a missing peer address cannot silently remove a voter. |
| [Failure isolation](#write-outcomes-and-retries) | Partially verified | An invalid request cannot prevent unrelated valid work from completing or damage later snapshots. |
| [Batch isolation](#write-outcomes-and-retries) | Known violation | Each caller receives its own result. One deadline cannot decide another caller's outcome. |
| [Request idempotency](#write-outcomes-and-retries) | Unimplemented | Repeating a logical operation after losing its reply would have no additional effect. |
| [Concurrent quorum reads](#read-freshness-and-progress) | Known violation | Independent reads complete when a healthy majority is available and replicas catch up. |
| [Lease reads](#read-freshness-and-progress) | Timing dependent | A successful read must reflect prior completed writes within the mode's timing assumptions. |
| [Operational readiness](#operational-readiness) | Known violation | A node reports ready only when it can safely serve the operations advertised for its role. |
| [Bounded resource use](#resource-limits) | Known violation | Pending requests, queues and retained WAL data stay within limits as a fixed keyspace is overwritten. |
| [Graceful degradation](#progress-under-load) | Known violation | Overload causes backpressure or explicit rejection. The cluster resumes normal progress when pressure subsides. |

The original observations come from [516a86a](https://github.com/igrgin/pulsardb/tree/516a86ad6523554a2d786cab01a97282555fe4ec).
Some experiments ran outside the repository. The [focused checks](#focused-checks)
cover a subset of the properties.

A known violation has a counterexample. Partial verification covers only the
cases exercised. An unimplemented property is a possible extension. When
a fix lands, keep the property, update its status and link the regression
test that demonstrates it. Keep detailed reproduction steps in the issue.

## Assumptions for experiments

Assume one Raft group. Replicas may pause, crash, restart or lose contact.
Messages may arrive late or out of order. During a partition, check every
successful result against the committed history. Check progress once a
majority of voters can communicate and run again. Test corruption and power
loss separately. Killing a process leaves the operating system's cache intact.

State the rules of the experiment before [comparing performance](benchmarking.md).
For example, a prototype that acknowledges writes before a required sync
changes what can survive a crash. Measure that trade-off separately.
A recovered replica serving an overwritten, uncommitted entry violates
the log ordering rule even if the experiment relaxes durability.

## State machine

The [live state machine](../internal/statemachine/statemachine.go) applies
commands in batch order. During restart the [coordinator](../internal/raft/coordinator/apply.go)
uses its own `replayEntry` path. The [replication tests](../test/integration/raft/replication_test.go)
check basic SET and DELETE across replicas. The [value tests](../test/integration/command/command_types_test.go)
exercise the supported types.

To check equivalence, run the same history through live application, WAL
replay and snapshot restore plus replay. Compare types, overwritten values,
deleted keys and keys never written. Include zero, false and empty values.

## Durability

Record which failures the configuration must tolerate and when a client
can receive success. The default `raft.wal.no-sync: true` skips per-record
syncs. [Raft still requests a sync](architecture.md#what-a-ready-contains)
through `Ready.MustSync`. Inject a failure at that sync and check that the
replica sends no messages or acknowledgments that depend on it.

Record successful writes, overwrites and deletes outside the cluster.
Track ambiguous timeouts separately. Run a clean restart as a control,
then repeat with an abrupt process exit. Compare the recovered values and
absent keys with the client history on every replica serving reads.
The [snapshot catch-up case](#recovery-and-membership) below lost visibility
of acknowledged writes after restart. It does not establish that the WAL
lost bytes on disk. Power-loss durability remains unverified.

## Recovery and membership

[Raft storage](../internal/raft/storage.go) rebuilds the in-memory log.
The coordinator separately restores the keyspace. Check both paths.

| Case | Observation | Verification |
|---|---|---|
| Snapshot and later writes | A restarted leader previously advertised an image from index 24 at 34. Its follower returned only 60 of 100 values despite matching the leader's applied index. | [TestRestartedSnapshotCatchUp](../test/integration/raft/snapshot_test.go) checks the installed image and ordered tail, then reads each voter directly. It also covers a no-tail control, overwrites, deletion, a second restart and a fresh write. The [storage test](../internal/raft/storage_test.go) changes term and membership after capture. |
| Admission after capture | A learner can reject a replacement leader's saved image because the learner joined after capture. | [TestLearnerAfterSnapshotFailover](../test/integration/raft/snapshot_failover_test.go) checks the separate image, direct reads and another restart with both populated and empty keyspaces. [Coordinator tests](../internal/raft/coordinator/snapshot_transfer_test.go) cover sync ordering, failures and empty installation over old data. |
| Replaced WAL suffix | A former leader replayed three discarded writes after a clean restart. Physical records can contain competing entries at the same index. | Replace an isolated leader's suffix, reconnect it and reopen twice. Check surviving values and absence of the discarded keys. |
| Failed restore or apply | A damaged image left 35 keys missing at an apparently current index. [Apply and replay](../internal/raft/coordinator/apply.go) can advance past a failed entry. | Corrupt a snapshot and inject an apply failure in separate runs. Require progress to stop at the last verified state. Block affected reads until a verified rebuild, then check old values and a new write. |
| Automatic snapshots | A single voter [restarted with zero voters](https://github.com/igrgin/pulsardb/issues/20). [Capture](../internal/raft/coordinator/snapshot.go) now records the applied configuration. It cannot repair missing membership in older snapshots. | The [snapshot tests](../test/integration/raft/snapshot_test.go) check terms against the committed entries Raft delivered in each saved Ready, two successive restarts with and without capture, loss and restoration of quorum, and learner promotion. The [removal test](../test/integration/raft/membership_test.go) reopens a surviving voter after a second snapshot. |
| Runtime membership | After restart and leadership transfer, a missing peer address led reconciliation to remove a runtime-added voter. | Add and promote a learner, restart an original voter, transfer leadership and check that all members remain reachable and replicate. |

The [full restart test](../test/integration/raft/recovery_test.go) can log
missing keys and continue. Check acknowledged values on both sides of the
snapshot boundary, including after a new write.

## Write outcomes and retries

Check gRPC status, response success and command error. A timeout after
proposal leaves the outcome unknown. A later GET shows the current value
but cannot, on its own, identify which caller wrote it.

- **Failure isolation.** A SET with a missing value or an empty wrapper
  returns `InvalidArgument` before batching. The processor also rejects
  typed nil wrappers from direct Go callers. The [command test](../internal/command/set_validation_test.go)
  checks the proposed batch, both valid replies and stored values. The
  [snapshot test](../test/integration/command/set_snapshot_test.go) checks
  that false, integer and double zero, an empty string and empty bytes
  retain their types after restart. Validation cannot repair malformed
  writes already in the WAL. Check expired requests separately under
  batch isolation.
- **Batch isolation.** The [batcher](../internal/command/batcher.go) takes
  the earliest deadline. When a test delayed the proposal by 150 ms, a caller
  with a 70 ms deadline caused a second caller with 2 s to receive gRPC OK with
  `NO_QUORUM`. Delaying application instead let both writes take effect.
  Check each reply and stored value in both cases. A genuine proposal
  failure may affect the whole batch. The [quorum-loss test](../test/integration/command/batching_test.go)
  uses a batch size of one.
- **Reply identity.** The [processor](../internal/command/processor.go) maps
  pending replies by event ID. Two writers reused ID 7 and the wrong writer
  received success. Overlap callers, deliver a late reply and verify the
  right recipient. Check registrations are released after completion,
  timeout and shutdown.
- **Idempotency.** Event IDs have no durable result history. Retrying a SET
  after a later DELETE can recreate the key. A retry design needs to define
  identity, conflicting reuse and retention. Verify the lost-reply case
  across failover and restart before claiming deduplication.

## Read freshness and progress

- **Quorum mode.** Two followers can generate the same [read context](../internal/raft/ops/readindex.go).
  All 60 sequential reads succeeded, but 29 of 60 paired reads timed out at
  600 ms. [TestConcurrentReads](../test/integration/raft/read_test.go)
  exercises the leader. Start reads together on two followers, then repeat
  after restarting one with an old reply still in flight. Check both values
  and deadlines.
- **Lease mode.** The default assumes bounded timing. After a long pause
  and an acknowledged overwrite on a new leader, the former leader returned
  the old value in 15 of 15 trials. Quorum reads timed out in that schedule.
  Test the modes separately. For a design that tolerates long pauses, require
  a fresh result or an explicit error on resume and a successful current
  read after recovery. The [promotion test](../test/integration/raft/snapshot_failover_test.go)
  pauses the old leader during capture and commits an overwrite elsewhere.
  It requires a direct GET on the former leader to return `Unavailable`
  and sends a GET with no client deadline through a learner. The learner
  must return a bounded error after its forwarded request is rejected.
  The test checks a successful read after catch-up, a new write in the
  replacement leader's term, two restarts of the former leader and shutdown
  of the learner.

## Operational readiness

The [metrics server](../internal/metrics/server.go) answers `/health` with
OK even before the cluster elects a leader. It checks process liveness.
The [coordinator](../internal/raft/coordinator/coordinator.go) continues
after a restore error. [Startup](../cmd/main.go) can then log
`Database Ready` once the quorum check passes and the client listener starts.

Start without a quorum, then repeat with a failed restore. Compare the
reported status with actual client results. Require the node to stay
unready until recovery and catch-up succeed. Afterward, read a known value,
confirm a deletion and send a new write to the leader. A follower should
still reject a direct write. Repeat the checks during a leadership change.

## Resource limits

The [processor](../internal/command/processor.go) keeps reply channels in
`Pending` after success. [Snapshot capture](../internal/raft/coordinator/snapshot.go)
also calls `SaveSnapshot` before `Compact`. [Storage](../internal/raft/storage.go)
can discard the index mappings needed to truncate the WAL prefix.

Set limits for in-flight work, queue depth and retained log bytes before
the run. Overwrite a fixed set of keys with unique request IDs across
several snapshot and compaction cycles. Include cancellations and a slow
peer. Check peak queue depth, heap and WAL size. Once traffic stops and
the peer catches up, queues should drain and pending counts should return
to baseline. Check that the retained WAL stays within the stated bound
and still supports restart.

## Progress under load

A batch of ten roughly 600 KB writes stalled even a later small write.
A roughly 6 MB snapshot also failed to reach a returning node. Check
serialized peer message sizes and recovery after rejection alongside
single-request limits.

[Raise the offered load](benchmarking.md#reproducible-comparison) above
capacity and then reduce it. Repeat with a slow follower and a healthy
majority. Record latency, successful operations, explicit rejections and
timeouts separately. Check that the cluster limits admission, continues
to commit work and serves a small write and read after the load falls
without a restart. During shutdown, exercise queued sends under the race
detector and verify that canceled reads never pass the read barrier.

## Focused checks

Run the command for the property under investigation from the repository root.

```sh
# State machine
go test -race -count=1 -v -run '^TestSetRejectsMissingVariantBeforeBatching$' ./internal/command
go test -p 1 -count=1 -v -run '^TestSetZeroValuesSurviveSnapshotRestart$' ./test/integration/command
go test -p 1 -count=1 -run \
  '^(TestBasicSetOperation|TestBasicDeleteOperation|TestCmdService_MultipleDataTypes)$' \
  ./test/integration/raft ./test/integration/command

# Recovery and membership
go test -count=1 -v -run '^TestRestartKeepsSnapshotSeparateFromInitialState$' ./internal/raft
go test -count=1 -race -v -run '^Test(SnapshotTransfer.*|EmptySnapshotReplacesStateAndReopens)$' ./internal/raft/coordinator
go test -p 1 -count=1 -v -run \
  '^Test(AutomaticSnapshot.*|ManualSnapshotTrigger|SlowPromotionLeaseRead|LearnerAfterSnapshotFailover|RemoveNodeFromCluster)$' ./test/integration/raft
go test -p 1 -count=1 -v -run \
  '^(TestRecoveryFromWALOnly|TestFullClusterShutdownAndRestart|TestFollowerCatchUpViaSnapshot|TestRestartedSnapshotCatchUp|TestConfStatePersistsAcrossRestart)$' \
  ./test/integration/raft

# Batching and retries
go test -p 1 -count=1 -v -run \
  '^(TestBatchBySize|TestFailBatchNoQuorum|TestCmdService_ConcurrentWritesDifferentKeys|TestCmdService_DeleteThenRecreate)$' \
  ./test/integration/command

# Reads
go test -p 1 -count=1 -v -run \
  '^(TestConcurrentReads|TestCmdService_ReadFromFollower_IsLeasedBasedTrue|TestCmdService_ReadFromFollower_IsLeasedBasedFalse)$' \
  ./test/integration/command ./test/integration/raft
```
