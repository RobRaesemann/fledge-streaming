baseline_start=2026-12-01T03:36:39-05:00
product_sha=733aa572b (no ingest-path changes)
harness_worktree=/home/box/.t3/worktrees/fledge/t3-90b95860-f8efe277c2ca9bc7
harness_commit=7b8b0ee89 plus uncommitted bench.cpp/CMakeLists.txt snapshot in harness-src/
hardware: 8-core KVM Intel Xeon (model 207, 1 thread/core), 15 GiB RAM, no swap, virtio 128G disks, Debian 13, kernel 6.12.113+

json_matrix_done=2026-12-01T03:46:17-05:00
json_cells=60/60 OK
json_csv=/workspace/fledge-bench/baseline-json.csv
json_medians=/workspace/fledge-bench/baseline-json-medians.csv
stream_ref_started=2026-12-01T03:46:17-05:00
notes: official runner was not restarted. stream_ref sqlitelb small batch=1 runs 1-2 HANG in warmup (1 sent, 0 acked, 60s). Do not fix streaming in this task.

BASELINE_DONE=2026-12-01T04:06:04-05:00
stream_ref_csv=/workspace/fledge-bench/baseline-stream-ref.csv
stream_ref_medians=/workspace/fledge-bench/baseline-stream-ref-medians.csv
stream_ref_cells=24 (sqlitelb: 6 OK / 6 HANG; sqlite: 12/12 HANG)
sqlitelb usable: batch 10 (1/3 OK, 20184.8 rps), batch 100 (2/3 OK, median ~69740 rps), batch 1000 (3/3 OK, median 97625 rps). batch 1 all HANG.
sqlite stream_ref: all HANG in warmup (0 acked). Consistent with known sqlite readingStream / hang issues. Not used as a throughput comparison.
official runner pid 1363934 has exited. Product SHA for this baseline remains 733aa572b.

# Post-change (Option 1: binary batched readings over REST)
post_tree=t3/batched-binary-ingest (product change 1af9054fa, tests/drivers 8b450bfa5), built -O3 in the worktree cmake_build; plugins via FLEDGE_ROOT=/tmp/fledge-bench-root-post (symlinks to that build)
post_matrix=2026-12-01T04:06:12 .. 04:19:24 (run_post_change.sh): binary then JSON control per run, same cells and flags as the baseline
binary_csv=/workspace/fledge-bench/binary.csv (= post-binary.csv) 60/60 OK, rows verified, content_type application/x-fledge-readings
json_control_csv=/workspace/fledge-bench/post-json-control.csv 60/60 OK, rows verified
sustain=2026-12-01T04:19:37 .. 04:40:02 (run_sustain.sh) sqlitelb batch 1000, 300 s each: JSON small 105450/s, binary small 117799/s (+11.7%), JSON large 7789/s, binary large 8523/s (+9.4%); no errors, no hangs, no downward drift
report=RESULTS.md, results.csv, results-medians.csv, tables.md, throughput.png, breakdown-batch1000.png, breakdown-batch100.png, sustain.png (tests/perf/storage_ingest/report.py)
note: chart.png (04:36) was not written by the lead; left untouched.
postgres: skipped (client only, no server).
