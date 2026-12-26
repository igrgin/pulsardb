# PulsarDB vs etcd Benchmark Comparison

> [!WARNING]
> This document preserves the original PulsarDB thesis benchmark evaluation and its conclusions.
> Results reflect the implementation, configuration and hardware used during that evaluation.
>
> For current correctness limitations and subsequent research findings, see [Correctness](correctness.md).
> For future performance evaluations, see [Benchmarking](benchmarking.md).

This document summarizes the benchmark comparison between PulsarDB and etcd from the thesis evaluation. The results
should be read as observations from one concrete deployment, not as universal performance claims about either system.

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

PulsarDB was still competitive in average and median service latency, which suggests that request execution was
efficient once a request was actively being handled. The larger issue was end-to-end waiting time. The thesis
interpretation is that PulsarDB's batching settings were not well matched to this moderate 50/50 workload: with only
half the traffic being writes, batches were often flushed by timeout before reaching the configured maximum size, so the
system paid batching wait cost without consistently receiving the full batching benefit.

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

PulsarDB clearly outperformed etcd under this heavier concurrent load. Neither system reached the 15,000 ops/s target,
which means both clusters were under pressure, but PulsarDB retired more useful work and completed the workload faster.

This is the scenario where PulsarDB's batching behavior aligned better with the workload. The denser flow of writes
allowed batches to fill closer to the configured maximum before proposal, amortizing consensus overhead more
effectively. The dashboards also showed stable leaders, stable terms, all peers present, and no meaningful error
activity, so the result reflects steady-state load behavior rather than recovery from instability.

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

PulsarDB produced the stronger result across throughput, average latency, median latency, and tail latency. Because this
scenario removed write replication, batching, and log persistence from the critical path, it is the cleanest comparison
of read-serving behavior.

The result matches PulsarDB's lease-based read design. When the leader's lease is valid, it can serve linearizable reads
locally without a full quorum round trip per request. That advantage becomes especially visible when all benchmark
operations are reads.

![PulsarDB read-only dashboard](images/read-only-pulsardb-dashboard.png)

![etcd read-only dashboard](images/read-only-etcd-dashboard.png)

## Overall Conclusions

Across the evaluated scenarios, PulsarDB was functionally comparable to etcd as a Raft-based distributed key-value store
and competitive in performance, but its strengths depended heavily on workload shape.

| Scenario                  | Winner   | Main Reason                                                                                             |
|---------------------------|----------|---------------------------------------------------------------------------------------------------------|
| Moderate mixed read-write | etcd     | Higher throughput, lower response latency, and tighter tail latency under balanced 50/50 traffic.       |
| High concurrency stress   | PulsarDB | Better throughput and lower latency when dense write traffic allowed batching to work more effectively. |
| Read-only workload        | PulsarDB | Lease-based reads reduced read coordination cost under sustained leader-directed read load.             |

The clearest improvement area for PulsarDB is batching configuration under moderate mixed traffic. In that scenario,
batches were often triggered by timeout before filling to the configured maximum, which likely increased queueing and
response latency. Lower batch size, shorter wait time, or adaptive batching would be reasonable follow-up experiments.

The benchmark also supports the broader conclusion that PulsarDB is a credible distributed database implementation. It
remained stable, preserved cluster health during the benchmark windows, and achieved strong results in high-concurrency
and read-heavy scenarios. Future comparisons should use more controlled hardware, larger and repeated runs, additional
workload mixes, stricter durability settings, different cluster sizes, and wider network conditions before drawing
broader production claims.

![PulsarDB all benchmark runs dashboard](images/all-runs-pulsardb-dashboard.png)

![etcd all benchmark runs dashboard](images/all-runs-etcd-dashboard.png)
