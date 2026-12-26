# Benchmarking PulsarDB

Start with the question the result would answer. If a batch takes too long,
is the cost in encoding, waiting for more writes, syncing the WAL or reaching
a quorum? Pick the smallest experiment that can separate those explanations.

## Choose a level

| Level | Example question | What to measure |
|---|---|---|
| Microbenchmark | How much does encoding 35 commands cost? How expensive is one store lookup or WAL append? | Time and allocations per operation, bytes processed and the cost of sync separately from append |
| Component | How does the batch timer affect proposal size? How long does snapshot capture block application? | Queue time, batch occupancy, flush reason, WAL syncs per batch, snapshot duration and applied lag |
| System | Can three real nodes sustain more successful writes at the same p99 latency? How does that compare with etcd? | Client throughput, latency distribution, failures, CPU, memory, disk and peer traffic |

A faster encoder may be invisible to clients if writes spend most of their
time waiting in the batcher. Use a component measurement to explain the
effect and a system run to see whether it matters end to end.

These are experiment designs. The repository has no pinned workload
generator or automated benchmark target yet. The [thesis comparison](benchmark-comparison.md)
records the original results and workload shapes.

## Quick exploration

For a first pass, change one thing, repeat a short workload and keep a few
notes. Record the two settings, the workload, the observed effect and any
errors. Stop once you know whether the idea merits a closer look.

For example, try a 2 ms batch wait alongside the default 20 ms. Keep the
limit at 35 commands. Try one writer, then 70 concurrent writers. Check the
returned values and count timer versus size flushes. If latency falls only
with one writer, investigate time spent waiting for the batch to fill.
Treat that as a lead until repeated runs confirm it.

## Reproducible comparison

Use this when deciding whether to adopt a change or publish a result.

1. **Define success.** For the timer experiment, seek lower p99 write
   latency at moderate load while preserving successful throughput under
   heavy load. Choose acceptable variation and a run budget up front.
2. **Match the starting conditions.** Use the same three hosts, leader
   placement, data, client build, seed, read mode and durability settings.
   Restore the same starting state before each run. Keep the actual node
   profiles and commands with the measurements.
3. **Vary the load.** Compare 1, 32 and 70 writers, each waiting for a
   response before sending again. Also run a fixed arrival rate with a
   50/50 read-write mix. Keep the scheduled start time when the client
   falls behind so queueing stays visible.
4. **Repeat in both orders.** One starting plan is three pairs of runs per
   workload with a 15-second warm-up and a 60-second sample. Alternate
   which configuration runs first. Report each run and the spread across
   pairs.
5. **Validate the result.** Let outstanding work settle. Check values,
   overwrites and deletions against an independent history before and after
   restart. For concurrent writes to one key, allow every ordering consistent
   with the history. Client completion order alone can differ from commit
   order.

If the generator saturates or leadership changes during a steady-state
comparison, keep the run, flag the interruption and investigate it separately.
Stop on incorrect data. Record the first mismatch alongside the timing data.

### What to save

| Area | Details |
|---|---|
| Build and hardware | Commit and local diff, Go version and flags, OS, CPU and memory limits, disk and filesystem, network latency, placement of clients and observers |
| Configuration | Node and voter count, batch size and wait, WAL sync policy, snapshot interval, initial WAL size, read mode, routing, deadlines and retries |
| Workload | Generator version and command, key distribution and seed, key and value sizes, mix, connections, concurrency, arrival rate, queue limits and measurement windows |
| Client results | Offered, started, completed and successful rates, p50, p95 and p99 by operation, retries, timeouts, command errors and writes with unknown outcomes |
| Internal measurements | Batch occupancy, flush reasons, WAL sync count and duration, CPU, heap and allocations, applied lag, peer traffic, snapshot time and disk growth |

Record scheduled start, actual send and completion. Separate client queue
delay from RPC latency. Preserve samples or mergeable histograms so you
can calculate percentiles across runs. Averaging p99 values gives a
different statistic. Mark missing measurements and keep profiling overhead
comparable.

## Compare the same behavior

Count an operation as successful only after checking both the gRPC status
and the command response. A completed RPC carrying `NO_QUORUM` contributes
zero successful writes. Record ambiguous timeouts separately.

For a WAL experiment, `raft.wal.no-sync: true` skips per-record sync.
[SaveReady](../internal/raft/storage.go) still calls Sync when Raft sets
`MustSync`. Count these calls and the separate snapshot and membership
syncs. To compare WAL implementations, keep the same required sync points.

Experiments with weaker durability or lease reads are useful. Give each
mode its own result and state what changed. For a comparison with etcd,
record the exact client read options on both sides. If the modes differ,
explain that difference alongside the numbers. Use the
[correctness properties](correctness.md) to choose the checks that go
with each experiment.
