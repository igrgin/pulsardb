# Benchmarking PulsarDB

Start with one decision. For example, would a shorter batch timer reduce
p99 write latency at moderate load without losing successful throughput
at high concurrency? Write down the acceptable change, workload, run
budget and stopping rule before collecting measurements.

The [thesis comparison](benchmark-comparison.md) preserves historical
results. The repository has no pinned workload generator or automated
benchmark target. Use the same versioned client and workload files on
both sides of a comparison and retain them with the results.

## Establish a comparable baseline

| Record | Include |
|---|---|
| Software | Commit, local diff, build command, Go version and flags, OS, generator version and client command |
| Deployment | CPU and memory limits, disk and filesystem, network latency, placement of clients and observers, node count, voting membership and initial leader |
| Durability | Effective `raft.wal.no-sync`, whether the Ready path honors `MustSync`, snapshot interval, storage reset procedure and starting WAL size |
| Reads | Effective `raft.lease-based-read`, quorum checks, routing to leader or followers, deadlines and retry policy |
| Writes | Batch count and wait, serialized sizes, key and value distributions, operation mix, keyspace, seed and starting data |
| Load | Warm-up, timed window, repetitions, order, concurrency, connections, target arrival rate, client queue limits and drain period |

Save the actual profiles used on each node. A run with less durable writes
or different read semantics answers a different question. Label it
separately. The default `no-sync` setting skips per-record sync while
[SaveReady](../internal/raft/storage.go) still performs required syncs.
Count those calls before attributing latency to storage.

## Example experiment for the batch timer

1. Use three voters on fixed hosts. Pin the same leader placement and use
   a fresh copy of the same preloaded data for each run. Check a sample of
   values before timing and retain the complete expected state.
2. Hold the batch size at 35. Compare the default 20 ms wait with one
   candidate, for example 2 ms. Keep durability and read mode fixed.
3. Start with one outstanding write, then 32 and 70 concurrent writers.
   A closed-loop client issues its next request after completion. This
   exposes timer-bound and size-bound behavior at different loads.
4. Repeat with a fixed arrival rate and a 50/50 read-write mix. Keep the
   scheduled arrival time even when the generator falls behind. Report
   offered, started, completed and successful rates separately.
5. Predeclare a bounded run plan, for example a 15-second warm-up and a
   60-second sample for three pairs per workload. Alternate which build
   runs first. Report each run and the spread across pairs.
6. Stop the comparison on incorrect data, unexpected leader turnover or
   a saturated generator. Retain the failed run and diagnose it before
   resuming. Measure failover as a separate experiment.

## Measure what the client saw

- Record scheduled time, send time and completion using a consistent
  clock. Separate client queue delay, RPC latency and total latency.
  Report p50, p95 and p99 by operation, plus the timeout and error counts.
  Preserve raw samples or mergeable histograms. Do not average percentiles.
- Check gRPC status, response success, command error and returned value.
  Count retries separately and track writes of unknown outcome. A completed
  RPC carrying `NO_QUORUM` contributes no successful write.
- Collect batch occupancy, timer versus size flushes, WAL sync count and
  duration, CPU, allocations, heap, queue depth, peer traffic, applied
  lag, snapshot time and disk growth. Record the source of each signal
  and mark missing instrumentation. Keep profiles out of the timed run
  unless both sides use the same profiling settings.
- Let outstanding work settle. Validate keys, overwrites and deletions
  against an independent history before and after restart. For concurrent
  writes to one key, check outcomes against permitted orderings. Client
  completion order alone may differ from commit order.

Publish the configuration, raw results, validation outcome and exceptions
together. Interpret faster runs alongside [known failure cases](guarantees.md).
Avoid absolute performance gates on shared CI runners.
