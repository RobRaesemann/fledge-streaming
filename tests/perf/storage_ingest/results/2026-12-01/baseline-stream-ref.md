# Old TCP stream path (reference only; small payload, batches 1-1000)

Hardware: 8-core KVM Intel Xeon (model 207, 1 thread/core), 15 GiB RAM, no swap, virtio 128G disks,
Debian 13, kernel 6.12.113+. A cloud VM, not an edge device. Product at 733aa572b (no ingest-path changes),
prebuilt -O3 in /workspace/t3-projects/fledge; harness tests/perf/storage_ingest (-O2), driver run_baseline.sh.
Closed loop, one client thread, one keep-alive connection, fresh databases per run, 3 runs per cell
(>= 3 s and >= 10 appends after a 0.5 s / 2 append warmup), medians. Postgres skipped (no server on the box).

#### sqlitelb, small payload: readings/s (median), p50 / p99 append latency ms

| batch | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | HANG (3/3) | – |
| 10 | 20,185 (0.41 / 1.84) (1/3 OK) | – |
| 100 | 69,741 (1.28 / 5.26) (2/3 OK) | – |
| 1000 | 97,625 (7.40 / 54.69) | – |

#### sqlite, small payload: readings/s (median), p50 / p99 append latency ms

| batch | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|
| 1 | HANG (3/3) | – |
| 10 | HANG (3/3) | – |
| 100 | HANG (3/3) | – |
| 1000 | HANG (3/3) | – |


sqlitelb: batch 1 hung in warmup in all 3 runs (1 reading sent, 0 acked, 60 s watchdog); batch 10 1/3 OK; batch 100 2/3 OK; batch 1000 3/3 OK. sqlite: all 12 runs hung in warmup (0 acked). These are the known defects of the old stream path (ENABLE_STREAMING=0 by default); they were recorded, not debugged.
