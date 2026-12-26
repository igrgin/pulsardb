# PulsarDB correctness

What should a client observe after a write, a leader change or a restart?
Use these properties to evaluate changes to the [current design](architecture.md).
For example, two replicas can report the same applied index and still return
different values. Check the values against an independent history of requests
and replies.

| Property | Status | Expected behavior |
|---|---|---|
| [Deterministic application](#state-machine) | Partially verified | Applying the same committed commands in order produces the same typed values and deletions. |
| [Snapshot consistency](#recovery-and-membership) | Known violation | The image, index, term and membership describe the same point in history. |
| [WAL replay](#recovery-and-membership) | Known violation | Restart preserves acknowledged writes. Superseded and uncommitted writes stay invisible. |
| [Membership](#recovery-and-membership) | Known violation | Restart preserves voters and learners and allows the group to make progress. |
| [Batch isolation](#write-outcomes-and-retries) | Known violation | Each caller receives its own result. One deadline cannot decide another caller's outcome. |
| [Request idempotency](#write-outcomes-and-retries) | Unimplemented | Repeating a logical operation after losing its reply would have no additional effect. |
| [Concurrent quorum reads](#read-freshness-and-progress) | Known violation | Independent reads complete when a healthy majority is available and replicas catch up. |
| [Lease reads](#read-freshness-and-progress) | Timing dependent | A successful read must reflect prior completed writes within the mode's timing assumptions. |

These observations come from [516a86a](https://github.com/igrgin/pulsardb/tree/516a86ad6523554a2d786cab01a97282555fe4ec).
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
A SET with no selected value variant currently passes wrapper validation
and can break the next snapshot. Test it separately from valid empty values.

## Recovery and membership

[Raft storage](../internal/raft/storage.go) rebuilds the in-memory log.
The coordinator separately restores the keyspace. Check both paths.

| Case | Observation | Verification |
|---|---|---|
| Snapshot and later writes | An image from index 24 was advertised at 34. A follower returned 60 of 100 expected values despite matching the leader's applied index. | Keep a follower offline across capture and later writes. Restart the source, let the follower catch up and read every key. |
| Replaced WAL suffix | A former leader replayed three discarded writes after a clean restart. Physical records can contain competing entries at the same index. | Replace an isolated leader's suffix, reconnect it and reopen twice. Check surviving values and absence of the discarded keys. |
| Failed restore or apply | A damaged image left 35 keys missing at an apparently current index. Apply errors can also be logged and skipped. | Inject a decode failure. Require progress to stop at the last successful entry or a verified rebuild before serving later reads. |
| Automatic snapshots | [Automatic capture](../internal/raft/coordinator/snapshot.go) passes nil for membership. A single voter restarted with zero voters. | Run [the snapshot and control cases](https://github.com/igrgin/pulsardb/issues/20). Check membership, the last acknowledged value and a new write. |
| Runtime membership | After restart and leadership transfer, a missing peer address led reconciliation to remove a runtime-added voter. | Add and promote a learner, restart an original voter, transfer leadership and check that all members remain reachable and replicate. |

[Manual snapshot tests](../test/integration/raft/snapshot_test.go) supply
membership explicitly. The [full restart test](../test/integration/raft/recovery_test.go)
can log missing keys and continue. Both can pass while recovery is wrong.

## Write outcomes and retries

Check gRPC status, response success and command error. A timeout after
proposal leaves the outcome unknown. A later GET shows the current value
but cannot, on its own, identify which caller wrote it.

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
  read after recovery.

## Progress under load

A batch of ten roughly 600 KB writes stalled even a later small write.
A roughly 6 MB snapshot also failed to reach a returning node. Check
serialized peer message sizes and recovery after rejection alongside
single-request limits. During shutdown, exercise queued sends under the
race detector and verify that canceled reads never pass the read barrier.

## Focused checks

Run the command for the property under investigation from the repository root.

```sh
# State machine
go test -p 1 -count=1 -run \
  '^(TestBasicSetOperation|TestBasicDeleteOperation|TestCmdService_MultipleDataTypes)$' \
  ./test/integration/raft ./test/integration/command

# Recovery and membership
go test -p 1 -count=1 -v -run \
  '^(TestRecoveryFromWALOnly|TestFullClusterShutdownAndRestart|TestFollowerCatchUpViaSnapshot|TestConfStatePersistsAcrossRestart)$' \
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
