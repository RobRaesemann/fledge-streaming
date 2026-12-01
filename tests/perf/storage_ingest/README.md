# Storage ingest benchmark

Measures the readings ingest path end to end with the real code:

    StorageClient::readingAppend -> HTTP POST /storage/reading
      -> StorageApi::readingAppend -> storage plugin (sqlitelb or sqlite) -> SQLite files

One invocation of `storage_ingest_bench` is one run and appends one CSV row.
A forked child hosts the real `StorageApi` with a real plugin on a fresh set of
databases (built from `scripts/plugins/storage/<plugin>/init.sql` and
`init_readings.sql`). The parent is the client: one `StorageClient`, one
thread, one keep-alive connection, closed loop. No product code is changed;
the harness reaches three private members with `#define private public`.

| file | what |
|---|---|
| `bench.cpp` | the benchmark (server child, client loop, verification, CSV) |
| `wire.cpp`, `wire.h` | TCP byte accounting |
| `run_matrix.sh` | driver: `matrix`, `stream`, `sustained` |
| `summarize.py` | CSV to markdown median table (Python 3 standard library) |
| `run_baseline.sh` | the exact driver of the official JSON baseline (before the product change) |
| `run_post_change.sh` | the same cells and flags after the change: binary, then a JSON control, per run |
| `run_sustain.sh` | 5 minute flat out runs, JSON and binary, with per 5 s interval rows |
| `report.py` | merges the CSVs into `results.csv`, median tables, and the PNG charts (matplotlib) |

## The binary readings format (what is being measured)

`StorageClient::readingAppend(vector<Reading *>)` sends JSON unless the binary
format is selected at run time:

    FLEDGE_READING_FORMAT=json|binary        # environment of the client process; default json

or `StorageClient::setReadingFormat(StorageClient::ReadingFormatBinary)` in code.
The binary body (`C/common/include/reading_binary_codec.h` documents the wire
format: magic, version byte, count, one length prefixed record per reading)
goes to the same keep-alive `POST /storage/reading` with
`Content-Type: application/x-fledge-readings`. The storage service decodes it
into Readings, rebuilds the exact JSON envelope the client would have sent and
calls the plugin as before; a malformed body gets HTTP 400. If a binary append
is rejected with a 4xx (e.g. an older storage service) the client resends the
batch as JSON and stays on JSON. `--format` of the harness simply sets
`FLEDGE_READING_FORMAT` before the client is created, and the server records
the Content-Type it received in the `content_type` column.

### Binary appends: envelope or direct

A storage plugin may export the optional `plugin_reading_append_binary`
(`C/common/include/reading_append_binary.h`; sqlitelb does). The storage
service then hands it the decoded readings and builds no JSON at all. With
`FLEDGE_BINARY_DIRECT=0` in the environment of the storage service, or with a
plugin that lacks the entry point, the decoded readings are re-encoded as the
JSON envelope as described above. That gives three arms from one build:

    ./storage_ingest_bench --format json   ...                          # json
    FLEDGE_BINARY_DIRECT=0 ./storage_ingest_bench --format binary ...   # binary-envelope
    ./storage_ingest_bench --format binary ...                          # binary-direct

The server child inherits the variable from the harness. Built with
`-DBENCH_HAVE_BINARY_DIRECT=ON` the harness records which arm really ran in
the notes (`append_arm=json|binary-envelope|binary-direct|binary-mixed`,
`prod_binary_direct_requests`, `prod_binary_direct_declined`): the `path`
column is `binary` for both binary arms. `binary-mixed` means the plugin
declined some batches (content it leaves to its JSON code, e.g. strings with
backslashes) and those went through the envelope after all.

## Build

Needs a built Fledge tree (`FLEDGE_ROOT`) for the shared libraries and plugins.

    export FLEDGE_ROOT=/path/to/built/fledge
    mkdir -p /tmp/fledge-bench-build && cd /tmp/fledge-bench-build
    cmake -DFLEDGE_ROOT=$FLEDGE_ROOT <repo>/tests/perf/storage_ingest
    make -j4

Two executables are built from the same sources:

* `storage_ingest_bench`: `storage_client.cpp` compiled as the product compiles it.
* `storage_ingest_bench_stream`: `storage_client.cpp` compiled with
  `-DENABLE_STREAMING=1` (the old TCP stream, reference only).

The client (`C/common/storage_client.cpp`) and the storage service sources
(`C/services/storage/*.cpp`) are compiled into the executables from
`BENCH_REPO_ROOT`. Everything else (Reading, HttpClient, Logger ...) comes from
`libcommon-lib.so` / `libservices-common-lib.so` in `BENCH_LIB_DIR`, and the
plugin is `dlopen`ed at run time from `$FLEDGE_ROOT/plugins/storage/<name>/`.

| cmake variable | default | meaning |
|---|---|---|
| `FLEDGE_ROOT` | `$ENV{FLEDGE_ROOT}` | built tree; also the run time default for plugin loading |
| `BENCH_LIB_DIR` | `${FLEDGE_ROOT}/cmake_build/C/lib` | where the two shared libraries are |
| `BENCH_REPO_ROOT` | the tree this directory is in | sources and headers compiled in, and `init*.sql` |
| `BENCH_OPT_FLAGS` | `-O2 -g` | optimisation flags (`-std=c++14` is always added) |
| `BENCH_HAVE_APPEND_COUNTERS` | `OFF` | use `StorageApi::getReadingAppendCounters()` |
| `BENCH_HAVE_APPEND_STATS` | `OFF` | use `StorageClient::getLastAppendStats()` |
| `BENCH_HAVE_BINARY_DIRECT` | `OFF` | the tree has `plugin_reading_append_binary`: time it as plugin time and add `append_arm=...` to the notes (needs `BENCH_HAVE_APPEND_COUNTERS`) |

To measure another worktree, build that worktree, then build the harness from
this directory against it. All three must describe the same tree, or the
executable mixes two versions of the code:

    W=/path/to/other/worktree            # built in $W/cmake_build, plugins in $W/plugins
    cmake -DFLEDGE_ROOT=$W -DBENCH_REPO_ROOT=$W -DBENCH_LIB_DIR=$W/cmake_build/C/lib \
          -DBENCH_HAVE_APPEND_COUNTERS=ON -DBENCH_HAVE_APPEND_STATS=ON \
          <repo>/tests/perf/storage_ingest
    FLEDGE_ROOT=$W ./storage_ingest_bench --format binary ...

`FLEDGE_ROOT` in the environment at run time decides where the plugin is
loaded from; `--scripts-root` decides where `init*.sql` come from (default
`BENCH_REPO_ROOT`).

## Run

    ./storage_ingest_bench --plugin sqlitelb --payload small --batch 100 --csv out.csv
    ./storage_ingest_bench --help

    # whole matrix, 5 runs per cell, rows appended as each run ends
    FLEDGE_ROOT=... OUT=/tmp/json.csv PHASE=baseline <dir>/run_matrix.sh matrix
    # the binary format (once the product has it)
    FLEDGE_ROOT=... OUT=/tmp/binary.csv PHASE=after FORMAT=binary <dir>/run_matrix.sh matrix
    # old stream reference
    FLEDGE_ROOT=... OUT=/tmp/stream.csv PHASE=baseline <dir>/run_matrix.sh stream
    # 5 minutes at 20000 readings/s, one row per 5 s in /tmp/soak-intervals.csv
    FLEDGE_ROOT=... OUT=/tmp/soak.csv DURATION=300 RATE=20000 BATCH=100 \
        PLUGIN=sqlitelb FORMAT=binary <dir>/run_matrix.sh sustained
    # table
    <dir>/summarize.py --hardware --title "..." /tmp/json.csv > /tmp/json.md

`run_matrix.sh` is configured with environment variables, listed at its top.

A run is: create databases, fork the server, generate readings, warm up
(0.5 s and at least 2 appends, not counted), timed window (at least 3 s AND at
least 10 appends), count the rows with the `sqlite3` command line tool, kill
the server, offline measurements, CSV row. The readings are generated before
the timed loop. Each append only gets fresh, strictly increasing user
timestamps (10 us apart), which is a `setUserTimestamp` call per reading
inside the timed loop.

Payloads: `small` is 5 datapoints (3 floats, 1 integer, 1 short string), about
224 bytes of `toJSON()`. `large` is 100 datapoints (60 floats, 20 integers,
20 strings) sized so that `toJSON()` is about 8 KB (`--large-bytes`). The
actual size is printed and recorded in the notes (`json_bytes_per_reading`).

`--format json|binary` sets `FLEDGE_READING_FORMAT` before the `StorageClient`
is created (the server child inherits it). With the product as it is today the
variable is ignored and `--format binary` ends with status `FORMAT_MISMATCH`,
because the server did not receive `application/x-fledge-readings`.

### Sustained mode

`--sustain-seconds S` makes the timed window exactly S seconds. `--rate R`
paces the appends to R readings per second (the append for reading n is not
started before `n / R` seconds; `max_lag_ms` in the notes is the worst lateness,
so a server that cannot keep up shows as a growing lag and a lower rate).
Every `--interval-seconds` a row is printed and appended to `--interval-csv`:

    phase,path,plugin,payload,batch,run,interval,elapsed_s,interval_s,readings,
    readings_per_s,appends,p50_ms,p99_ms,max_ms,client_cpu_pct,server_cpu_pct,server_rss_mb

A stall shows as an interval that is longer than asked for with a large
`max_ms`; drift shows in `readings_per_s` and `server_rss_mb`. The database
grows for the whole run (roughly 150 bytes per small reading), so check the
space under `--workdir` before a long flat out run.

### Docker constrained three way run

`docker/run_docker_matrix.sh` runs the three arms (`json`, `binary-envelope`
with `FLEDGE_BINARY_DIRECT=0`, `binary-direct`; sqlitelb) under Docker CPU and
memory limits and then, with dockerd stopped, the same thing on the host
without limits:

    setsid nohup tests/perf/storage_ingest/docker/run_docker_matrix.sh </dev/null >/dev/null 2>&1 &

* One container per run and one container at a time: `docker run --cpus <c>
  --memory <m>g --memory-swap <m>g --network none`, configs `--cpus` 2 and 4
  times 4, 6 and 8 GB. The client and the storage service (the forked child)
  are in the same container. The image (`docker/Dockerfile`, debian:trixie-slim)
  holds only runtime libraries: the executables, libraries, plugins and the
  `sqlite3` tool are the host's, bind mounted read only at their host path.
  The databases are on the host disk (`WORKDIR`, bind mounted), so their page
  cache counts against the container's memory limit.
* Matrix per config with the cells, flags and timeouts of `run_post_change.sh`
  (arms interleaved per run), then `DURATION` (300) s sustained runs with
  batch 1000 in the corner configs, then in the others while the projected
  total stays within `BUDGET_S` (`SUSTAIN_OTHERS=auto|all|none`; the decision
  is logged).
* `docker/in_container.sh` is the container's command. It records `cpu.max`,
  `memory.max`, `memory.swap.max` and, before and after the benchmark,
  `cpu.stat` (`nr_periods`, `nr_throttled`, `throttled_usec`, `usage_usec`),
  `memory.events` (`oom`, `oom_kill`), `memory.peak` and `memory.current`.
  With the exit code (137 = killed), `docker inspect .State.OOMKilled` and the
  host's free memory these go to `docker-<c>c-<m>g-cgroup.csv`, one row per
  run, joined to the result rows by (config, arm, payload, batch, run).
* Output in `OUT` (`/workspace/fledge-bench`): `docker-<c>c-<m>g-matrix.csv`,
  `-sustain.csv`, `-sustain-intervals.csv`, `-cgroup.csv`, `host-3way-matrix.csv`,
  `host-3way-ledger.csv`, `sustain-direct.csv`, `sustain-direct-intervals.csv`,
  `docker-run.log`, and `DOCKER_3WAY_DONE` last. The `phase` column is
  `docker-<c>c-<m>g`, `sustain-docker-<c>c-<m>g`, `host` or `sustain`.
* Resumable: started again with the same `OUT`, it skips every cell that has
  a result row or a ledger row (a failed run is in the ledger and is not
  repeated). It starts dockerd when needed and stops it when it ends, also on
  a signal, after removing its own containers (label `fledge-bench3w`).

## Columns

| column | meaning |
|---|---|
| `phase`, `path`, `plugin`, `payload`, `batch`, `run` | labels. `path` is the format (`json`, `binary`) or `stream_ref` / `stream_ref_sync` |
| `status` | `OK`, or `HANG` (watchdog fired inside the append loop), `TIMEOUT` (watchdog fired elsewhere), `APPEND_FAILED` (readingAppend returned false), `ROWS_MISMATCH`, `NOT_STORED` (stream: rows missing), `FORMAT_MISMATCH` (server did not get the requested format), `NOT_STREAMING`, `SETUP_ERROR`, `HARNESS_KILLED` |
| `readings` | readings acknowledged in the timed window |
| `appends` | `readingAppend` calls in the timed window |
| `duration_s` | length of the timed window |
| `readings_per_s` | `readings / duration_s` |
| `p50_ms`, `p99_ms`, `max_ms` | client visible latency of one `readingAppend` call |
| `client_cpu_us_per_reading` | CPU time of the client process (all threads) over the window / readings. Includes the harness's own restamping of the batch |
| `server_cpu_us_per_reading` | CPU time of the server child (user + system, all threads) over the window / readings |
| `body_bytes_per_reading` | HTTP request body bytes as seen by the server / readings |
| `wire_bytes_per_reading` | TCP payload bytes, both directions, / readings |
| `encode_us_per_reading` | offline: building the request body the way the client does (JSON envelope, or `ReadingBinaryCodec::encode`) |
| `server_handler_us_per_reading` | wall time from entry of the POST `/storage/reading` resource to the release of the response |
| `server_decode_us_per_reading`, `server_reencode_us_per_reading` | binary path only, from the product's counters (see "Counter hooks"); `NA` otherwise |
| `plugin_us_per_reading` | wall time inside `plugin_reading_append` (for the stream: `plugin_readingStream`) |
| `json_parse_us_per_reading` | offline: RapidJSON parse of an identical JSON envelope |
| `content_type` | `Content-Type` the server received on the POST (`none` when there is no such header, which is what the JSON client sends today); `tcp-stream` for the stream |
| `rows_verified` | `yes` when the row count in the database equals the readings acknowledged over the whole run, warm up included |
| `notes` | `key=value` items separated by `;` : start time, load average, sizes, wire split, row counts, first server/client error, ... |

`NA` means not measured or not applicable.

## How things are measured

**Wire bytes.** `wire.cpp` defines `read`, `write`, `send`, `recv`, `writev`,
`sendmsg`, `recvmsg` (and friends) in the executable. Boost.Asio in the client
binds to these; each calls the real libc function and adds the returned byte
count when the descriptor is a TCP socket. Counting is on in the client
process only, so the number is every TCP payload byte the client sent plus
every byte it received during the timed window: request line, headers, body
and the response. TCP/IP headers and ACKs are not included. As a cross check
the sum of `tcpi_bytes_acked` + `tcpi_bytes_received` from `TCP_INFO` on the
client's sockets is compared with it (`tcpinfo_vs_wire_pct` in the notes,
expected `+0.000`).

**CPU.** Client: `CLOCK_PROCESS_CPUTIME_ID` of the client process, delta over
the timed window. Server: the CPU clock of the child process
(`clock_getcpuclockid(pid)`, which is the same utime + stime that
`/proc/<pid>/stat` reports but with nanosecond instead of 10 ms resolution;
the code falls back to `/proc/<pid>/stat` if the clock is not available and
says which was used in `server_cpu_from`). Both include every thread.

**Server timers.** The POST resource for `/storage/reading` is wrapped: the
wrapper records the `Content-Type` and body size, and hands the product
handler a response object whose release (which is when Simple-Web-Server
sends it) stops the timer. The plugin's `readingsAppendPtr` is replaced by a
trampoline that times the real call. The totals live in a `MAP_SHARED`
anonymous mapping created before the fork. `handler - plugin` is the cost of
the service outside the plugin (queueing to the worker pool, payload string
copy, registry, response).

**Offline numbers.** `encode_us_per_reading` and `json_parse_us_per_reading`
are measured after the server has been killed, single threaded, over the same
batches. The parse uses the plugin's method: `ParseInsitu` on a copy for
sqlitelb payloads over 10240 bytes, `Parse` otherwise.

**Rows.** After the timed window the harness counts, with the `sqlite3`
command line tool, the rows of every table named `readings` or `readings_<n>...`
in every `readings*.db` of the run directory, and compares that with the
readings in appends that returned true. The tables found are in the notes
(`tables=`): sqlitelb writes `readings.readings`, the sqlite plugin
`readings_1.readings_1_1`.

## Counter hooks

Both are off by default and are switched on from cmake once the product has
the interfaces. Search `bench.cpp` for `COUNTER HOOK` and `CLIENT STATS HOOK`.

* `-DBENCH_HAVE_APPEND_COUNTERS=ON`: `copyProductCounters()` in the server
  child copies `StorageApi::getReadingAppendCounters()` (jsonRequests,
  binaryRequests, binaryRejected, readingsDecoded, bodyBytes, decodeNs,
  reencodeNs, pluginNs, handlerNs) into the shared mapping, at the end of
  every request and every 10 ms. `decodeNs` and `reencodeNs` fill
  `server_decode_us_per_reading` and `server_reencode_us_per_reading` when
  binary requests were counted; the others go in the notes as `prod_*`, next
  to the harness's own handler and plugin timers.
* `-DBENCH_HAVE_APPEND_STATS=ON`: the client loop sums
  `StorageClient::getLastAppendStats()` after each append and reports
  `client_stats_encode_ms_per_append`, `client_stats_request_ms_per_append`
  and `client_stats_binary_appends` in the notes.
* The binary codec is used for the offline encode (and an offline decode in
  the notes) when `<reading_binary_codec.h>` exists (`__has_include`).
* Independently of those, product code may call the weak symbol
  `storage_ingest_bench_record("decode"|"reencode", ns)`; see the comment
  above its definition.

## Old stream reference

`storage_ingest_bench_stream` uses the old TCP stream once the client switches
(the user timestamps imply far more than 25 readings/s, so it switches on the
first append). `readingAppend` returns after `writev` with no acknowledgement,
so throughput is measured to the point where the plugin has been handed every
reading, and the rows are polled in the database afterwards.

* `stream_ref`: flat out, as a client would. The server stops reading when a
  reading is not completely in its receive buffer, so this is expected to end
  in `HANG` (see `tests/unit/C/services/storage/streaming/STREAMING_REPRO.md`).
* `stream_ref_sync` (`--stream-sync 1`): the harness does not send the next
  block until the plugin has been handed the previous one. This is flow
  control the product does not have. It gives a number for what the stream
  costs when it works; latency then includes the wait for the server.

Never run the stream with blocks of 10000 readings or with the large payload.

## Caveats

* Loopback, one client, one connection, closed loop: this measures the cost
  of the path, not a deployment. Client and server compete for the same cores.
* The server child is the benchmark executable after `fork()`, with the
  default service settings (1 HTTP thread, worker pool of 5). There is no
  management core, no storage registry traffic and no purge running.
* Every run starts on empty databases; cells with large batches write more
  rows per run than cells with small batches.
* SQLite runs with the plugin's own settings (WAL). Durability settings and
  the disk decide a lot of the absolute numbers.
* `-O2 -g` is used for the sources compiled into the executable; the shared
  libraries and plugins are whatever the Fledge tree was built with (recorded
  only for the harness, as `opt=` in the notes).
* The wire byte interposer adds two atomic increments per socket call in the
  client. It is the same for every format.
* The first `ERROR` / `FATAL` log line of the client and of the server is
  captured and put in the notes.
* A `HANG` run leaves through `_exit` after killing the server; its database
  directory is removed like any other unless `BENCH_KEEP_DB=1`. The harness
  only ever removes directories it created directly under `--workdir`.
