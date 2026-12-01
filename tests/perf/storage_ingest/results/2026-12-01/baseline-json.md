# JSON baseline (before any product change)

Hardware: 8-core KVM Intel Xeon (model 207, 1 thread/core), 15 GiB RAM, no swap, virtio 128G disks,
Debian 13, kernel 6.12.113+. A cloud VM, not an edge device. Product at 733aa572b (no ingest-path changes),
prebuilt -O3 in /workspace/t3-projects/fledge; harness tests/perf/storage_ingest (-O2), driver run_baseline.sh.
Closed loop, one client thread, one keep-alive connection, fresh databases per run, 3 runs per cell
(>= 3 s and >= 10 appends after a 0.5 s / 2 append warmup), medians. Postgres skipped (no server on the box).

#### sqlitelb, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | 3,445 (0.24 / 0.89) | – |
| 10 | 18,978 (0.47 / 1.65) | – |
| 100 | 66,895 (1.35 / 5.09) | – |
| 1000 | 109,418 (8.04 / 19.99) | – |
| 10000 | 116,394 (84.45 / 104.50) | – |

#### sqlitelb, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | 2,431 (0.36 / 1.78) | – |
| 10 | 5,242 (1.71 / 7.14) | – |
| 100 | 7,659 (11.68 / 21.97) | – |
| 1000 | 7,739 (126.51 / 170.38) | – |
| 10000 | 7,270 (1,374 / 1,434) | – |

#### sqlite, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | 5,240 (0.13 / 1.15) | – |
| 10 | 34,878 (0.23 / 0.82) | – |
| 100 | 67,623 (1.32 / 4.56) | – |
| 1000 | 100,288 (9.25 / 18.25) | – |
| 10000 | 108,978 (90.19 / 115.04) | – |

#### sqlite, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | 3,397 (0.23 / 1.67) | – |
| 10 | 6,056 (1.50 / 5.96) | – |
| 100 | 8,255 (11.18 / 17.32) | – |
| 1000 | 5,947 (155.97 / 246.43) | – |
| 10000 | 7,281 (1,361 / 1,567) | – |

#### Where the time goes (µs per reading, medians; batch 1000)

| plugin | payload | path | wall | client encode | HTTP + wire + client other | server decode | server re-encode | plugin (parse + insert) | of which JSON parse (offline est.) | server other | server CPU | client CPU | body B/reading |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sqlitelb | small | JSON (baseline, before change) | 9.1 | 2.0 | 0.6 | 0.0 | 0.0 | 6.2 | 0.5 | 0.3 | 5.2 | 2.3 | 227 |
| sqlitelb | large | JSON (baseline, before change) | 129.2 | 47.3 | 9.9 | 0.0 | 0.0 | 62.8 | 11.2 | 9.2 | 64.8 | 55.7 | 8,202 |
| sqlite | small | JSON (baseline, before change) | 10.0 | 2.0 | 0.7 | 0.0 | 0.0 | 7.0 | 0.4 | 0.3 | 6.7 | 2.3 | 227 |
| sqlite | large | JSON (baseline, before change) | 168.1 | 51.0 | 21.6 | 0.0 | 0.0 | 83.4 | 11.7 | 12.2 | 78.7 | 71.2 | 8,202 |
