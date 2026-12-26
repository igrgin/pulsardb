# PulsarDB vs etcd Benchmark Comparison

These are historical thesis results from one deployment. The tables and dashboard images preserve the original
measurements. The repository lacks the inputs needed to rerun them exactly. See the [benchmarking guide](benchmarking.md)
for new comparisons and the [failure model](guarantees.md) for the limits of the current implementation.

The comparison used the same benchmark tool, workload definitions, dataset size, and key distribution for both
databases. Both systems were monitored during the runs with Prometheus and Grafana so the benchmark results could be
interpreted alongside cluster health and runtime behavior.

## Benchmark Setup

The benchmark used a three-node local-area-network cluster on heterogeneous consumer-grade machines. The strongest
machine also hosted the benchmark tool, Prometheus, and Grafana. Because the hardware was not symmetrical and the
environment was not isolated from auxiliary workloads, the results are most useful as a direct comparison within this
specific setup.

![Benchmark environment](images/benchmark-environment.png)

The read path differed between the systems. PulsarDB used its gRPC command API and lease-based read behavior, while etcd
was tested through its standard client-facing API.

![Read path comparison](images/benchmark-read-path-comparison.png)

Prometheus scraped runtime metrics while the benchmark tool generated load, and Grafana dashboards were used to confirm
that measured differences happened during stable cluster operation rather than failover, re-election, or quorum loss.

![Observability flow](images/benchmark-observability-flow.png)

The benchmark scenarios were:

| Scenario                | Connections | Concurrency |  Target Rate | Operations |
|-------------------------|------------:|------------:|-------------:|-----------:|
| Load phase              |         100 |         100 | 15,000 ops/s |    100,000 |
| Mixed read-write        |         256 |         256 | 10,000 ops/s |    100,000 |
| High concurrency stress |       2,000 |       2,000 | 15,000 ops/s |    100,000 |
| Read performance        |         500 |         500 | 30,000 ops/s |    200,000 |

![Benchmark scenario mapping](images/benchmark-scenarios.png)

All scenarios used a skewed key-access model, where a smaller group of hot keys received a larger share of operations.

![Benchmark key distribution](images/benchmark-key-distribution.png)

## Reproducibility Notes

This repository includes the benchmark summary and dashboard screenshots, but not a complete reproducible benchmark
bundle. To independently reproduce or audit the numbers, the following artifacts should be captured alongside this
document:

- exact benchmark tool name, version, command lines, workload files, generator parameters, and random seeds,
- exact PulsarDB commit, node configuration, startup commands, and storage reset procedure,
- exact etcd version, startup flags, storage reset procedure, and client options,
- machine specifications, operating system versions, network topology, and background workload notes,
- Prometheus scrape configuration and retention window,
- Grafana dashboard JSON or panel query definitions,
- raw benchmark output for every run, including failed or discarded runs,
- timestamps connecting raw benchmark output to the dashboard screenshot windows.

Without those artifacts, the results should be treated as a documented thesis evaluation snapshot rather than a
benchmark suite that can be rerun directly from the repository.

## Mixed Read-Write Results

The moderate mixed workload used Workload A: a 50/50 read-write mix with 256 connections, concurrency of 256, a target
rate of 10,000 operations per second, and 100,000 total operations.

| Metric               |       PulsarDB |           etcd | Better Result |
|----------------------|---------------:|---------------:|---------------|
| Throughput           | 9,122.87 ops/s | 9,801.93 ops/s | etcd          |
| Avg service latency  |      19.749 ms |      20.714 ms | PulsarDB      |
| p50 service latency  |      16.559 ms |      19.615 ms | PulsarDB      |
| p95 service latency  |      44.863 ms |      35.359 ms | etcd          |
| p99 service latency  |      85.055 ms |      46.303 ms | etcd          |
| Avg response latency |     606.563 ms |     120.515 ms | etcd          |
| p50 response latency |     763.903 ms |     111.935 ms | etcd          |
| p95 response latency |   1,156.095 ms |     226.815 ms | etcd          |

etcd delivered the stronger overall result in this scenario. It stayed closer to the configured target rate, accumulated
much less response latency, and had a tighter tail-latency profile.

PulsarDB's average and median service latency were close to etcd's, while end-to-end response latency was higher.
The thesis attributed part of this gap to batches flushing on the timer before filling at moderate write rates.
Testing that explanation requires varying the timer while measuring batch occupancy and client queue delay.

![PulsarDB mixed read-write dashboard](images/mixed-pulsardb-dashboard.png)

![etcd mixed read-write dashboard](images/mixed-etcd-dashboard.png)

## High Concurrency Stress Results

The high-concurrency stress scenario also used Workload A, but increased pressure to 2,000 connections, concurrency of
2,000, a target rate of 15,000 operations per second, and 100,000 total operations.

| Metric               |        PulsarDB |           etcd | Better Result |
|----------------------|----------------:|---------------:|---------------|
| Throughput           | 10,066.77 ops/s | 7,994.99 ops/s | PulsarDB      |
| Avg service latency  |      137.472 ms |     173.075 ms | PulsarDB      |
| p50 service latency  |      126.719 ms |     156.031 ms | PulsarDB      |
| p95 service latency  |      218.879 ms |     320.511 ms | PulsarDB      |
| p99 service latency  |      249.215 ms |     398.591 ms | PulsarDB      |
| Avg response latency |    1,491.417 ms |   2,165.716 ms | PulsarDB      |
| p50 response latency |    1,841.151 ms |   2,344.959 ms | PulsarDB      |
| p95 response latency |    2,205.695 ms |   2,942.975 ms | PulsarDB      |
| p99 response latency |    2,250.751 ms |   3,031.039 ms | PulsarDB      |

PulsarDB recorded higher throughput and lower latency in this run. Both systems fell short of the target rate.
Denser writes may have allowed fuller batches. The dashboards showed stable leaders and terms, but the available
artifacts cannot isolate batching from other costs or verify the outcome of every request.

![PulsarDB high concurrency dashboard](images/high-concurrency-pulsardb-dashboard.png)

![etcd high concurrency dashboard](images/high-concurrency-etcd-dashboard.png)

## Read-Only Workload Results

The read-only benchmark used Workload C, consisting entirely of `GET` operations. It ran with 500 connections,
concurrency of 500, a target rate of 30,000 operations per second, and 200,000 total operations.

| Metric               |        PulsarDB |            etcd | Better Result |
|----------------------|----------------:|----------------:|---------------|
| Throughput           | 13,288.06 ops/s | 11,117.49 ops/s | PulsarDB      |
| Avg service latency  |        28.73 ms |       34.183 ms | PulsarDB      |
| p50 service latency  |       25.839 ms |       30.879 ms | PulsarDB      |
| p95 service latency  |       49.791 ms |       57.535 ms | PulsarDB      |
| p99 service latency  |       61.247 ms |       72.895 ms | PulsarDB      |
| Avg response latency |    1,406.155 ms |     1,702.21 ms | PulsarDB      |
| p50 response latency |    1,517.567 ms |    1,836.031 ms | PulsarDB      |
| p95 response latency |    1,640.447 ms |    1,947.647 ms | PulsarDB      |
| p99 response latency |    1,677.311 ms |    1,969.151 ms | PulsarDB      |

PulsarDB recorded higher throughput and lower latency in this read-only run. Lease mode can avoid a quorum round
trip on each request. The repository lacks the exact etcd read options, so this comparison cannot establish equivalent
read guarantees. The run did not test a paused leader or measure PulsarDB with quorum reads.

![PulsarDB read-only dashboard](images/read-only-pulsardb-dashboard.png)

![etcd read-only dashboard](images/read-only-etcd-dashboard.png)

## Interpreting the results

| Scenario | Higher measured throughput | Question for a controlled rerun |
|---|---|---|
| Moderate mixed read-write | etcd | How much of the response time comes from client queuing and the batch timer? |
| High concurrency stress | PulsarDB | How does batch occupancy change at fixed durability and offered load? |
| Read-only workload | PulsarDB | How do equivalent quorum reads compare at the same routing and concurrency? |

Cluster health during these windows cannot establish safe recovery, linearizability or functional equivalence.
Retain client histories and verify state after restart in future runs.

![PulsarDB all benchmark runs dashboard](images/all-runs-pulsardb-dashboard.png)

![etcd all benchmark runs dashboard](images/all-runs-etcd-dashboard.png)
