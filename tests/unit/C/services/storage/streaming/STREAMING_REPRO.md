# Storage reading-stream hang reproduction

These tests try to reproduce the three theories for the storage reading stream
hang (the reason `ENABLE_STREAMING` is `0` in `C/common/storage_client.cpp`).
They do not fix anything.

## What the harness exercises

`RunStreamReproTests` puts the real code paths in one process:

* **Client:** `C/common/storage_client.cpp` compiled with `-DENABLE_STREAMING=1`.
  `readingAppend` goes to `openStream` and then `streamReadings`.
* **Server:** the real `StorageApi` (HTTP `POST /storage/reading/stream`),
  `StreamHandler` / `StreamHandler::Stream::handleEvent` (`BlkHdr`/`RdHdr`/`RdBody`)
  and `queueInsert` to `StorageApi::readingStream`.
* **Plugin:** the real `sqlitelb` or `sqlite` plugin, dlopen'ed from
  `$FLEDGE_ROOT/plugins/storage/<name>/lib<name>.so`. It runs against fresh
  databases built from `scripts/plugins/storage/<name>/init*.sql`.

Each case runs in a forked child with a watchdog (default 25 s, 10 s for the
sweep). The parent kills the child with SIGKILL 5 s after that. A case that
does not reach a consistent end state in time is reported as `HANG_TIMEOUT`
and the test fails. "Consistent" means the server is back in `BlkHdr`, every
sent block has been seen, and both socket queues are empty.

The test only *observes* internals. It uses `#define private public` around
three headers to read `StorageClient::m_streaming`, `StorageApi::streamHandler`
and the `Stream` state machine. It also uses a `writev()` interposer that records
every return value and can optionally pace writes, plus the Fledge `Logger`
interceptor, `FIONREAD`/`SIOCOUTQ`, `/proc/self/task/<tid>/{syscall,wchan}` and
`ss -tnmi` for both stream sockets.

Outcomes:

| outcome | meaning |
|---|---|
| `PASS` | stream in sync and every reading from an append that returned `true` was read back via `readingFetch` |
| `HANG_TIMEOUT` | no consistent state before the timeout (client blocked, or server stuck waiting in a state) |
| `DESYNC` | server logged `incorrect header found` and closed the stream |
| `NOT_STORED` | protocol completed and in sync, but the rows are not in the database |
| `INCONCLUSIVE` | the trigger could not be forced (gtest SKIP) |
| `SETUP_ERROR` / `CRASH` | harness problem, not a result (see "Harness caveats") |

## How to run

```sh
export FLEDGE_ROOT=/path/to/built/fledge     # needs plugins/storage/{sqlite,sqlitelb} and cmake_build/C/lib
mkdir -p /tmp/fledge-build/streaming-build && cd /tmp/fledge-build/streaming-build
cmake -DCMAKE_BUILD_TYPE=Debug <repo>/tests/unit/C/services/storage/streaming
make
./RunStreamReproTests --gtest_filter='Plugins/StreamRepro.*'        # 8 cases x 2 plugins
./RunStreamReproTests --gtest_filter='Plugins/StreamReproSweep.*'   # (c) size sweep
```

The executable is deliberately not called `RunTests`, so `tests/unit/C/scripts/RunAllTests.sh`
builds it but does not run it. These tests are expected to fail until the
stream is fixed.

The CMake file links `common-lib`/`services-common-lib` from `tests/unit/C/lib`
if present, and otherwise from `$FLEDGE_ROOT/cmake_build/C/lib`.

Environment knobs:

| variable | default |
|---|---|
| `STREAM_REPRO_TIMEOUT` | 25 (seconds) |
| `STREAM_REPRO_SWEEP_TIMEOUT` | 10 (seconds) |
| `STREAM_REPRO_LOG` | `/tmp/fledge-build/stream-repro.log` |
| `STREAM_REPRO_WORKDIR` | `/tmp/fledge-build/stream-repro` |

Every case writes `START`/`END` lines with UTC timestamps, outcome and elapsed
time to `STREAM_REPRO_LOG`, plus the evidence notes. The full Fledge log of
each case is in `<workdir>/run-<ts>-<pid>/<plugin>/<case>-<n>/fledge.log`.

## Official run (2026-12-01, Debian 13, kernel 6.12, loopback)

* Log: `/tmp/fledge-build/stream-repro.log` (run `run-20261130-223546-1179643`)
* gtest output: `/tmp/fledge-build/stream-repro-main.out` (`--gtest_repeat=3`)
  and `/tmp/fledge-build/stream-repro-sweep.out`
* Kernel defaults: `tcp_rmem=4096 131072 6291456`, `rmem_max=212992`
* Fledge base: 1f3b12121

### Cases

| case | theory | what it does |
|---|---|---|
| `a_partial_writev_natural` | a | default buffers, 5 blocks x 1000 readings x 1 KB (about 100 KB per `writev`), no signals |
| `a_partial_writev_interrupted_resend` | a | client `SO_SNDBUF` 4096, 1000 x 512 B readings, SIGUSR1 storm (no `SA_RESTART`) on the client thread during `writev`, then resend the same vector like `Ingest::processQueue`, then one more block |
| `b_exact_10000_block` | b | block of exactly `RDS_BLOCK` = 10000 small readings, then 3 x 50-reading blocks. Client `writev` paced 3 ms per 99-reading chunk (timing only) so the (c) window deadlock cannot get in first |
| `b_control_9999_block` | b control | same, 9999 readings |
| `c_oversized_reading_16MB` | c | one reading with a 16 MiB payload |
| `c_control_32KB_reading` | c control | one reading with a 32 KiB payload |
| `c_small_segments_16KB_readings` | c variant | client `SO_SNDBUF` 4096, 3 x 250 x 16 KB readings |
| `c_burst_9999_small_readings` | c variant | 9999 small readings, unpaced burst |

### Results: elapsed seconds per iteration (1 / 2 / 3)

Iteration 3 hit a harness bug after `sqlitelb c_oversized_reading_16MB` (see
"Harness caveats"). Its later rows are not results and are shown as `n/a`.

| case | sqlitelb | sqlite |
|---|---|---|
| a_partial_writev_natural | **HANG** 25.14 / HANG 25.12 / HANG 25.10 | **HANG** 25.14 / HANG 25.10 / n/a |
| a_partial_writev_interrupted_resend | **DESYNC** 4.35 / DESYNC 2.11 / DESYNC 6.15 | **DESYNC** 3.39 / DESYNC 10.57 / n/a |
| b_exact_10000_block | HANG* 25.11 / **DESYNC** 3.94 / DESYNC 17.16 | **DESYNC** 9.03 / DESYNC 3.85 / n/a |
| b_control_9999_block | **PASS** 2.09 / PASS 2.13 / PASS 4.37 | NOT_STORED 3.81 / NOT_STORED 2.14 / n/a |
| c_oversized_reading_16MB | **HANG** 35.09** / HANG 25.14 / HANG 25.99 | **HANG** 25.13 / HANG 25.17 / n/a |
| c_control_32KB_reading | **PASS** 2.18 / PASS 0.79 / (harness CRASH 1.79) | NOT_STORED 0.87 / NOT_STORED 0.86 / n/a |
| c_small_segments_16KB_readings | HANG 25.19 / HANG 25.13 / n/a | HANG 25.14 / HANG 25.11 / n/a |
| c_burst_9999_small_readings | HANG 23.75 / HANG 23.74 / n/a | HANG 23.73 / NOT_STORED 3.51 / n/a |

\* The 10000-reading desync was logged here too (`Expected reading header 10000 of 10000 in block 2 ...`).
The case was recorded as a hang because the client then sat 23 s in `futex`
(`futex_wait_queue`) inside the following `readingAppend`, which was reopening
the stream. Iteration 3 shows the same reopen stall: 17 s. See "Other observations".

\*\* The watchdog fired but the child had not exited 5 s later, so the parent killed it.

### (c) size sweep: one reading of N KB, 10 s timeout, single iteration

| size | sqlitelb | sqlite |
|---|---|---|
| 64 KB | PASS 0.78 | NOT_STORED 0.87 |
| 128 KB | HANG 8.74 | not run (sweep stopped) |
| 256 KB | HANG 8.73 | not run |
| 512 KB | HANG 8.73 | not run |
| 1 MB | HANG 8.74 | not run |
| 2 MB | HANG 8.75 | not run |
| 4 MB | HANG 10.12 | not run |
| 8 MB | HANG 10.14 | not run |

## Verdicts

### (a) Partial writev not resumed, resend desyncs: confirmed as a mechanism, but not as a naturally occurring short write

* **No natural short `writev` was seen.** The `writev` interposer recorded
  `short=0` in every case on both plugins. A blocking TCP `writev` with no
  `SO_SNDTIMEO` does not return early; it blocks. For example,
  `a_partial_writev_natural`: `stream writev calls=28 short=0 failed=0 maxRequested=106837`.
* **The large-block natural case still hangs**, but through the (c) mechanism:
  `client thread ... phase=large-block syscall=writev(20) wchan=wait_woken`, with the server in
  `proto=RdBody readingNo=164 blockSize=1000 readingSize=1062 serverFIONREAD=314 serverSO_RCVBUF=131072`.
  The client socket shows `backoff:6`, about 2.5 MB queued, and is fully
  receive-window limited (`rwnd_limited`).
* **Forcing an incomplete `writev` always desyncs: 5 of 5 runs, both plugins.**
  A signal storm makes `writev` return `-1 EINTR` after the block header and two
  99-reading chunks are already on the wire (an earlier dev run also produced a
  real short write, `144384 of 1627310`). `streamReadings` returns `false`,
  leaving `m_streaming` true and a half block on the socket. The resend, as
  `Ingest::processQueue` does it, then produces:
  `ERROR: Expected reading header 198 of 1000 in block 2, but incorrect header found 0x5244424b`
  (`0x5244424b` is `RDS_BLOCK_MAGIC`). The server closes the stream, the next
  write gets `ECONNRESET`, the client reopens, and readings are lost: in one
  sqlitelb dev run, 30 rows stored versus 60 the client reported as appended.

So "an incomplete write is not resumed, and the resend desyncs the server" is
real, but on a blocking socket it needs a signal (or a send timeout) to happen.
The natural large-block failure is the (c) hang.

### (b) A block of exactly 10000 readings never returns to BlkHdr: confirmed (both plugins)

With paced writes, after the big block the server is left in
`proto=RdHdr readingNo=10000 blockSize=10000`. `handleEvent` takes the
`(m_readingNo % RDS_BLOCK) == 0` branch, which inserts with `commit=false`
and never sets `BlkHdr`. The next block header is then parsed as a reading header:

```
ERROR: Expected reading header 10000 of 10000 in block 2, but incorrect header found 0x5244424b
```

This was seen in every `b_exact_10000_block` run on both plugins (5 of 5,
including the run recorded as HANG). The stream is closed and the following
block is silently lost: the client's first append after the 10000 block
returned `true`. On sqlitelb, `readingFetch` returned 10080 / 10030 rows
against 10130 the client believed were stored. The 9999 control **PASSed on
sqlitelb in about 2 s** (2.09 / 2.13 / 4.37 s) with all rows stored. The sqlite
9999 control completed the protocol but was `NOT_STORED` (see the table-mapping bug below).

### (c) Single reading larger than the receive buffer: confirmed (both plugins)

The 16 MiB reading hangs every time:
`client thread ... syscall=writev(20) wchan=wait_woken`, with the server in
`proto=RdBody readingSize=16777261 serverFIONREAD=128624 serverSO_RCVBUF=131072`.
`ss` shows the server receive memory full (`skmem:(r130304,rb131072,...)`) and
the client `rwnd_limited 100%` with zero-window probe `backoff:6`.

`RdBody` waits until `available()` covers the whole reading. The kernel will
never queue more than the receive buffer, so neither side moves. The 32 KB
control passed on sqlitelb (2.18 / 0.79 s), and so did 64 KB in the sweep.
From 128 KB upwards every size hung (128 KB case: `readingSize=131117 FIONREAD=126192 skmem r129625/rb131072`).
On this host the practical threshold is therefore the default `SO_RCVBUF`
(131072): the stuck receive buffer never autotunes, because the server stops
reading. On sqlite the 32 KB / 64 KB controls completed the protocol but were
`NOT_STORED`, because `readingStream` inserts into `readings_1.readings_1`, which
the multi-table schema no longer has:
`ERROR: SQLite3 storage plugin raising error: readingStream: no such table: readings_1.readings_1`.
That is a separate data-loss bug, not a hang.

### Related loopback window deadlock (do not over-claim)

`c_small_segments_16KB_readings` and `c_burst_9999_small_readings` hang with
*small* readings. This is the same receive-window wait as (c), triggered by
kernel memory accounting rather than reading size. The server is stuck needing
a few more bytes than are queued (`RdHdr` with `FIONREAD=12` against a 16-byte
header, or `RdBody` with 28 against 55, 314 against 1062, 13549 against 16421).
Meanwhile skb truesize has filled `SO_RCVBUF` (`skmem r108480..129472 / rb131072`)
with only a handful of data bytes, the advertised window is 0, and the sender's
zero-window probes back off (`backoff:6`).

Every such hang had `SO_RCVBUF` still at 131072. The runs that got through had
autotuned to about 3 MB. It is intermittent (sqlite `c_burst` passed the
protocol in iteration 2) and was seen here on loopback with very bursty
senders. It supports the (c) design flaw, "wait for N bytes in the socket
before reading", as the likely field hang. These cases were added during
investigation, and their timing sensitivity means they should not be quoted as
deterministic repros of the original theories.

### Other observations (not fixed, recorded only)

* **Token-edge stall:** sometimes the token header and the first block arrive
  in the same `EPOLLET` edge. The `AwaitingToken` branch returns after the token
  exchange without draining, so the first block sits unread (`proto=BlkHdr blockNo=0 FIONREAD=2565`)
  until more data arrives. The harness logs it as `OBSERVED token-edge stall` and carries on.
* **Slow reopen after a desync:** reopening the stream after a desync sometimes
  took 10–23 s, with the client thread in `futex` during `openStream`. This is
  plausibly the `StreamHandler::handler` loop holding `m_streamsMutex` almost
  continuously while `createStream` waits for it. Not proven.
* No SIGPIPE was raised in these runs (the closed stream surfaced as `ECONNRESET`).
  The test installs a SIGPIPE counter because the south service does not ignore SIGPIPE.

## Harness caveats

* **Iteration 3 cascade:** in iteration 3, `sqlitelb c_control_32KB_reading`
  polled `StorageApi::getListenerPort()` before the acceptor was open. Boost
  threw `local_endpoint: Bad file descriptor`, the exception escaped the forked
  child into gtest, and the child kept running the remaining tests as a second
  runner. That produced the `CRASH` / `SETUP_ERROR` rows (duplicate work
  directories) after that point, and the second process in the sweep. These are
  harness artefacts, not product results.
* **Fix applied after the official run:** the poll now catches the exception,
  and the child body is wrapped so it can never return into gtest. The
  committed `tests.cpp` contains both fixes. The official logs above were
  produced by the binary just before them; that does not affect iterations 1
  and 2 or the first five iteration-3 sqlitelb rows. The sweep was stopped
  after sqlite 64 KB.
* **Pacing:** the (b) cases pace the client `writev` (3 ms per 99-reading chunk)
  so the (c)-style window deadlock cannot mask the 10000 boundary. Pacing only
  changes timing; the bytes sent are unchanged.
* **Product code:** the only product change is
  `#ifndef ENABLE_STREAMING / #define ENABLE_STREAMING 0 / #endif` in
  `C/common/storage_client.cpp`. `stream_handler.cpp` and the `writev` loop are untouched.
