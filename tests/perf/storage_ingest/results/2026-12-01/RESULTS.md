# Binary batched readings over the REST append path: results

**Option 1** sends a batch of readings as a compact binary body
(`Content-Type: application/x-fledge-readings`) on the existing keep-alive
`POST /storage/reading`, instead of the JSON envelope. The client picks the
format at run time with `FLEDGE_READING_FORMAT=json|binary`; JSON is the default.
The storage service decodes the binary body into Readings, then rebuilds exactly
the JSON envelope the client would have sent (byte-identical, verified by unit
tests). So plugins, registry notifications, statistics and the HTTP response
are unchanged, and postgres would take the same path. A malformed body gets
HTTP 400. If a server rejects binary with a 4xx, the client resends the batch
as JSON and stays on JSON.

## Bottom line

* **Binary batching helps, modestly, and only at batch sizes of about 100 and up.**
  Same build, same time window, binary vs JSON:
  * small readings (5 datapoints): +7% to +17% readings/s at batch 100 to 10000;
  * large readings (~100 datapoints, ~8 KB JSON): +4% to +11%;
  * batches 1 and 10: no difference beyond noise (−8% to +4%);
  * 5-minute sustained runs (sqlitelb, batch 1000): **+11.7%** small (117.8k vs 105.4k
    readings/s) and **+9.4%** large (8.5k vs 7.8k readings/s). No errors, no hangs, no
    downward drift. p50/p99 latency is slightly lower with binary.
* **The storage plugin dominates, not JSON parsing or HTTP.** At batch 1000 the
  plugin call (RapidJSON parse, re-serialise each reading, SQLite insert) is 67%
  of the per-reading wall time for small readings and 50% for large. The JSON
  parse inside it is only about 5% (small) to 9% (large) of the wall time; that
  is an offline estimate (RapidJSON `Parse` of the identical envelope, timed
  outside the plugin). HTTP and the wire are about 6–7%. The other big item is the
  client's `Reading::toJSON()`: 23% (small) and 36% (large) of the wall time, which
  is mostly `ostringstream` and `snprintf("%.10f")` per value rather than anything
  inherent to JSON.
* **What binary removes, and what it moves.** It removes nearly all client encode
  cost: 2.1 → 0.1 µs/reading small, 45 → 3 µs large. Body bytes drop 29% for small
  readings (227 → 162 B) but only 1% for large, string-heavy readings. The server
  still has to produce JSON for the plugin, so decode plus re-encode adds 0.9 µs
  (small) and 29 µs (large) per reading to the **storage service**, even with the
  fast byte-identical envelope writer. Total CPU per reading falls (−13% small, −6%
  large), but storage-service CPU per reading **rises 15% (small) and 46% (large)**.
  With many south services feeding one storage service, that is the wrong
  direction for large readings.
* **Against the old TCP stream (reference only):** where it did not hang
  (sqlitelb, batches 10–1000) it was no faster than JSON over HTTP: 97.6k vs 108k
  readings/s at batch 1000. Binary at batch 1000 is 127k. On sqlite it hung in all 12
  runs, and on sqlitelb at batch 1 in all 3 runs. So the HTTP path has no
  throughput gap to close against the stream. Binary batching beats it while
  keeping HTTP's request/response safety.
* **The ceiling is the plugin.** With encode and HTTP at zero, small batches of
  1000 on sqlitelb would gain at most about 40% (9.2 → 6.5 µs/reading); binary
  gets 17% of that. Larger wins need (a) a plugin entry point that takes decoded
  readings, skipping the JSON envelope, its parse and the per-reading RapidJSON
  re-serialise, worth up to about 1 µs (small) or about 40 µs (large) per reading
  of server time by these measurements; and/or (b) a faster `toJSON()` on the
  JSON path (the fast writer used on the server here would work), which helps
  every existing client without any format change.

## What was measured

Harness: `tests/perf/storage_ingest/` (C++). It forks a child that hosts the real
`StorageApi` plus the real `sqlitelb` or `sqlite` plugin on fresh databases built
from `scripts/plugins/storage/<plugin>/init*.sql`. The parent process is the
client: one `StorageClient`, one thread, one keep-alive HTTP connection, closed
loop over loopback TCP. Each run warms up (0.5 s / 2 appends), then measures for
at least 3 s and at least 10 appends. Every run checks the row count in the
database against the readings acknowledged; all 204 matrix runs that returned OK
were verified, and every binary run was received by the server as
`application/x-fledge-readings`.

Columns: readings/s; client-visible append latency (p50/p99/max); client and
server CPU per reading (getrusage / `/proc/<pid>/stat`); body and wire bytes per
reading (TCP payload both ways via syscall interposition, cross-checked with
TCP_INFO); client encode (offline); server handler, decode, re-encode and plugin
time (product counters plus a trampoline around `plugin_reading_append`); and
offline RapidJSON parse time. See `tests/perf/storage_ingest/README.md`.

Matrix: sqlitelb and sqlite × payload small (5 datapoints, ~224 B JSON) and large
(100 datapoints, ~8.2 KB JSON) × batch 1, 10, 100, 1000, 10000 × 3 runs, medians.
Run order:

1. **JSON baseline** (`baseline-json.csv`, 60/60 OK): taken before any product
   change, product at 733aa572b prebuilt -O3, driver `run_baseline.sh`.
2. **Old stream reference** (`baseline-stream-ref.csv`): small payload, batches 1–1000 only.
3. Then the product change, rebuilt -O3 from this worktree. **Binary**
   (`binary.csv` = `post-binary.csv`, 60/60 OK) and a **JSON control on the same
   build** (`post-json-control.csv`, 60/60 OK) ran interleaved: binary then JSON for
   every run, same cells and flags (`run_post_change.sh`).
4. **Sustained**: sqlitelb, batch 1000, small and large, JSON and binary, 300 s
   each, flat out, 5 s intervals (`sustain.csv`, `sustain-sqlitelb-intervals.csv`).

Postgres: **skipped**. Only `postgresql-client` is installed; there is no server,
and Docker and systemd were off limits. The server path is plugin-agnostic (it
hands the plugin the same JSON), so postgres would take the same path.

## Hardware

8-core KVM Intel Xeon (model 207, 1 thread/core), 15 GiB RAM, no swap, virtio
128G disks, Debian 13, kernel 6.12.113+, g++ 14, SQLite 3.48.0 (static). **A cloud
VM, not an edge device.** SQLite files on the local virtio disk (ext4, page
cache, default plugin pragmas).

## Results (medians of 3 runs)

Columns are readings/s, with (p50 / p99) append latency in ms. "binary vs JSON
(after)" compares binary with the JSON control from the same build and time window.

#### sqlitelb, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|---:|
| 1 | 3,445 (0.24 / 0.89) | 3,464 (0.25 / 0.97) | 3,507 (0.24 / 1.29) | HANG (3/3) | +1% |
| 10 | 18,978 (0.47 / 1.65) | 19,825 (0.44 / 1.66) | 19,474 (0.43 / 1.78) | 20,185 (0.41 / 1.84) (1/3 OK) | -2% |
| 100 | 66,895 (1.35 / 5.09) | 65,458 (1.36 / 4.55) | 70,128 (1.31 / 4.32) | 69,741 (1.28 / 5.26) (2/3 OK) | +7% |
| 1000 | 109,418 (8.04 / 19.99) | 108,381 (8.33 / 17.34) | 126,604 (7.10 / 15.30) | 97,625 (7.40 / 54.69) | +17% |
| 10000 | 116,394 (84.45 / 104.50) | 118,829 (82.45 / 108.99) | 139,027 (72.40 / 91.84) | – | +17% |

#### sqlitelb, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|
| 1 | 2,431 (0.36 / 1.78) | 2,234 (0.36 / 2.14) | 2,103 (0.40 / 1.72) | -6% |
| 10 | 5,242 (1.71 / 7.14) | 5,168 (1.76 / 7.15) | 5,314 (1.69 / 7.08) | +3% |
| 100 | 7,659 (11.68 / 21.97) | 7,591 (11.86 / 21.28) | 8,395 (10.65 / 19.80) | +11% |
| 1000 | 7,739 (126.51 / 170.38) | 8,112 (122.96 / 131.08) | 8,606 (116.62 / 129.99) | +6% |
| 10000 | 7,270 (1,374 / 1,434) | 6,887 (1,433 / 1,522) | 7,353 (1,355 / 1,418) | +7% |

#### sqlite, small payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | old stream (reference) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|---:|
| 1 | 5,240 (0.13 / 1.15) | 6,423 (0.13 / 0.48) | 6,152 (0.13 / 0.52) | HANG (3/3) | -4% |
| 10 | 34,878 (0.23 / 0.82) | 33,143 (0.25 / 0.95) | 30,596 (0.25 / 1.32) | HANG (3/3) | -8% |
| 100 | 67,623 (1.32 / 4.56) | 70,733 (1.30 / 4.14) | 80,862 (1.14 / 3.88) | HANG (3/3) | +14% |
| 1000 | 100,288 (9.25 / 18.25) | 100,412 (9.42 / 15.50) | 114,537 (8.13 / 15.72) | HANG (3/3) | +14% |
| 10000 | 108,978 (90.19 / 115.04) | 109,960 (90.59 / 108.71) | 122,049 (81.36 / 97.26) | – | +11% |

#### sqlite, large payload: readings/s (median), p50 / p99 append latency ms

| batch | JSON (baseline, before change) | JSON (after change, control) | binary (after change) | binary vs JSON (after) |
|---:|---:|---:|---:|---:|
| 1 | 3,397 (0.23 / 1.67) | 3,322 (0.24 / 0.80) | 3,109 (0.26 / 0.81) | -6% |
| 10 | 6,056 (1.50 / 5.96) | 5,450 (1.64 / 7.01) | 5,673 (1.56 / 6.63) | +4% |
| 100 | 8,255 (11.18 / 17.32) | 7,564 (11.88 / 22.08) | 8,214 (10.85 / 20.56) | +9% |
| 1000 | 5,947 (155.97 / 246.43) | 7,944 (124.14 / 148.72) | 8,248 (119.87 / 154.74) | +4% |
| 10000 | 7,281 (1,361 / 1,567) | 7,508 (1,317 / 1,426) | 7,873 (1,249 / 1,349) | +5% |

#### Where the time goes (µs per reading, medians; batch 1000)

| plugin | payload | path | wall | client encode | HTTP + wire + client other | server decode | server re-encode | plugin (parse + insert) | of which JSON parse (offline est.) | server other | server CPU | client CPU | body B/reading |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sqlitelb | small | JSON (baseline, before change) | 9.1 | 2.0 | 0.6 | 0.0 | 0.0 | 6.2 | 0.5 | 0.3 | 5.2 | 2.3 | 227 |
| sqlitelb | small | JSON (after change, control) | 9.2 | 2.1 | 0.6 | 0.0 | 0.0 | 6.2 | 0.5 | 0.3 | 5.4 | 2.3 | 227 |
| sqlitelb | small | binary (after change) | 7.9 | 0.1 | 0.7 | 0.3 | 0.6 | 5.9 | 0.4 | 0.3 | 6.2 | 0.5 | 162 |
| sqlitelb | large | JSON (baseline, before change) | 129.2 | 47.3 | 9.9 | 0.0 | 0.0 | 62.8 | 11.2 | 9.2 | 64.8 | 55.7 | 8,202 |
| sqlitelb | large | JSON (after change, control) | 123.3 | 45.0 | 7.8 | 0.0 | 0.0 | 61.8 | 11.3 | 8.7 | 63.0 | 51.1 | 8,202 |
| sqlitelb | large | binary (after change) | 116.2 | 3.1 | 13.9 | 10.5 | 18.2 | 59.2 | 12.6 | 11.3 | 91.9 | 15.4 | 8,115 |
| sqlite | small | JSON (baseline, before change) | 10.0 | 2.0 | 0.7 | 0.0 | 0.0 | 7.0 | 0.4 | 0.3 | 6.7 | 2.3 | 227 |
| sqlite | small | JSON (after change, control) | 10.0 | 2.1 | 0.7 | 0.0 | 0.0 | 6.9 | 0.4 | 0.3 | 6.7 | 2.4 | 227 |
| sqlite | small | binary (after change) | 8.7 | 0.1 | 0.7 | 0.3 | 0.6 | 6.8 | 0.4 | 0.3 | 7.5 | 0.5 | 162 |
| sqlite | large | JSON (baseline, before change) | 168.1 | 51.0 | 21.6 | 0.0 | 0.0 | 83.4 | 11.7 | 12.2 | 78.7 | 71.2 | 8,202 |
| sqlite | large | JSON (after change, control) | 125.9 | 47.2 | 8.1 | 0.0 | 0.0 | 61.1 | 11.7 | 9.6 | 63.4 | 55.2 | 8,202 |
| sqlite | large | binary (after change) | 121.2 | 3.4 | 15.4 | 10.8 | 19.1 | 60.3 | 11.8 | 12.3 | 94.1 | 17.1 | 8,115 |

#### 5-minute sustained runs (sqlitelb, batch 1000, max rate, one client thread)

Closed-loop, 300 s measured after a short warmup. Interval rows every 5 s in `sustain-sqlitelb-intervals.csv`. All four runs status OK, rows verified.

| path | payload | readings/s | p50 ms | p99 ms | interval min–max readings/s | readings in 300 s | body B/reading |
|---|---|---:|---:|---:|---:|---:|---:|
| JSON | small | 105,450 | 8.62 | 17.14 | 99,123 – 110,586 | 31,635,000 | 227 |
| binary | small | 117,799 | 7.69 | 16.11 | 109,683 – 124,372 | 35,340,000 | 162 |
| JSON | large | 7,789 | 126.95 | 154.70 | 7,236 – 8,213 | 2,337,000 | 8,202 |
| binary | large | 8,523 | 115.98 | 146.05 | 7,988 – 9,050 | 2,558,000 | 8,115 |

Binary vs JSON over the 5-minute runs: small +11.7%, large +9.4%. Rates stayed in a fairly tight band (no collapse).


"Wall" is 1e6 / readings per second for the closed loop. "HTTP + wire + client
other" is wall − client encode − server handler. "plugin" is the time inside
`plugin_reading_append`. "of which JSON parse" is an offline RapidJSON `Parse` of
the same envelope. "server other" is handler − decode − re-encode − plugin
(request copy, registry, response).

### Sustained 5-minute runs (sqlitelb, batch 1000, flat out)

| run | readings/s | 5 s interval min–max | first 30 s → last 30 s | p50 / p99 / max ms | server CPU µs/reading | client CPU µs/reading | rows verified |
|---|---:|---:|---:|---:|---:|---:|---|
| JSON small | 105,450 | 99,123–110,586 | +1.0% | 8.6 / 17.1 / 60.2 | 5.9 | 2.5 | 31,635,000 yes |
| binary small | 117,799 (**+11.7%**) | 109,682–124,372 | −0.4% | 7.7 / 16.1 / 37.9 | 6.8 | 0.5 | 35,340,000 yes |
| JSON large | 7,789 | 7,236–8,213 | +6.1% | 127 / 155 / 179 | 65.2 | 51.9 | 2,337,000 yes |
| binary large | 8,523 (**+9.4%**) | 7,988–9,050 | +1.0% | 116 / 146 / 184 | 91.1 | 15.4 | 2,558,000 yes |

None of the four runs had errors, hangs or a falling trend. Storage-service RSS
grew slightly over each run (small 27 → 30–33 MB, large 188–203 → 222–246 MB),
consistent with the SQLite page cache.

### Charts

* `throughput.png`: readings/s vs batch size, JSON before, JSON after (control),
  binary, and old stream, for each plugin and payload.
* `breakdown-batch1000.png`, `breakdown-batch100.png`: where the time per reading goes.
* `sustain.png`: per-interval throughput of the 5-minute runs.

## Caveats

* Cloud VM with SQLite on local virtio disk and a warm page cache. Edge hardware
  (ARM, SD or eMMC) will have a much more expensive insert, which makes the
  plugin share even larger and the binary gain smaller in relative terms.
* One client thread, closed loop, one storage-service HTTP thread (the service
  default). Real deployments have several south services appending
  concurrently; there, the extra storage-service CPU of binary large readings matters more.
* 3 runs per cell. Variance is visible: one baseline run of sqlite / large /
  batch 1000 stalled for 9 s (784 readings/s). During the baseline other agents
  were compiling on the box (load1 median 2.6, max 5.0, against about 2.0 for the
  post-change runs). Use the same-build JSON control for binary vs JSON; the
  baseline shows the JSON path did not regress (the control is within noise of it).
* The baseline used the prebuilt tree (`/workspace/t3-projects/fledge`, -O3); the
  post-change runs used this worktree built the same way (-O3, same SQLite). The
  harness was the same commit and flags (-O2) for both.
* The JSON parse share is an offline estimate, not a timer inside the plugin. The
  plugin's "insert + rest" includes RapidJSON re-serialising each reading's
  `reading` object and escaping it before the SQLite insert.
* The old stream reference uses harness flow control (it waits until the server
  has drained each append) and counts rows in whatever table `readingStream`
  writes to. It is a reference, not a supported path, and it was not debugged.
* Batch 1 and 10 differences (±8%) are within run-to-run noise.

## Implementation summary

* `C/common/include/reading_binary_codec.h`, `C/common/reading_binary_codec.cpp`:
  wire format v1. A 12-byte header (magic `FRDB`, version byte, flags, count),
  then one length-prefixed record per reading: asset, user_ts, ts, datapoints with
  1-byte type tags covering every `DatapointValue` type, nesting limited to 64.
  All lengths are checked before any allocation; trailing bytes, count mismatches
  and record length mismatches are rejected. There is no batch-size boundary, and
  readings of 16 MB and more work. `toJSONEnvelope()` is the fast byte-identical
  envelope writer (exact integer `%.10f`; `toString()` fallback for other types).
* `C/common/storage_client.cpp`, `include/storage_client.h`: the
  `FLEDGE_READING_FORMAT` and `setReadingFormat()` switch, the binary POST, the
  fallback to JSON, and `getLastAppendStats()`.
* `C/services/storage/storage_api.cpp`, `include/storage_api.h`: dispatch on
  Content-Type, decode → JSON envelope → the existing plugin/registry/response
  path, HTTP 400 for malformed bodies, and `getReadingAppendCounters()`.
* Tests: `tests/unit/C/common/test_reading_binary_codec.cpp` (30 tests) and
  `tests/unit/C/services/storage/binary_append` (7 end-to-end tests with real
  sqlitelb; built but not run by RunAllTests because it needs a plugin under
  FLEDGE_ROOT).

## Tests

* `tests/unit/C/scripts/RunAllTests.sh` (FLEDGE_ROOT = this worktree): **384 tests, 0 failures**, every
  directory passed. That is the 354 existing tests plus the 30 new `ReadingBinaryCodec*` tests in
  `tests/unit/C/common`. (`tests/unit/C/common` runs every test 200 times.)
* `RunBinaryAppendTests` (7 end-to-end tests with real sqlitelb, `FLEDGE_ROOT=/tmp/fledge-bench-root-post`):
  7/7 pass. These cover: JSON is still the default; the env switch; binary and JSON store identical rows;
  8 malformed bodies → HTTP 400 with nothing stored; batches of 10000 and 10001; 4 MB readings;
  fallback to JSON against a server without binary support.
* The codec float formatter was mutation-checked: breaking tie rounding makes the
  printf-equivalence test fail.
* While running the suite I found that the CMake files of the stream repro tests (and of the new
  endpoint test) did not link libpython, which the unit-test `common-lib` needs. That made
  "Tests for ./services/storage/streaming failed" a build failure that predates this change. Both
  CMake files now link Python3; the stream repro executable is still built but not run.

## Files

`baseline-json.{csv,md}`, `baseline-json-medians.csv`,
`baseline-stream-ref.{csv,md}`, `baseline-stream-ref-medians.csv`, `binary.csv`
(= `post-binary.csv`), `post-json-control.csv`, `results.csv` (all matrix rows),
`results-medians.csv`, `tables.md`, `sustain.csv`,
`sustain-sqlitelb-intervals.csv`, the PNG charts, and the run logs (`*-run.log`).
