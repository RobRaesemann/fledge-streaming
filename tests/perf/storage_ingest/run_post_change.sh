#!/usr/bin/env bash
# Post-change matrix: the same cells, runs and flags as run_baseline.sh, on a
# build of the changed tree. For every run the binary path is measured and then
# the JSON path again on the same build (a control: it shows whether the JSON
# path moved and keeps binary vs JSON comparisons on one build and one time window).
#
#   W=<worktree> ROOT=<FLEDGE_ROOT with plugins built from W> BUILD=<harness build> \
#   OUT=<dir> run_post_change.sh
#
# The harness must be built with -DBENCH_HAVE_APPEND_COUNTERS=ON -DBENCH_HAVE_APPEND_STATS=ON
# against W (see README.md).
set -euo pipefail
W=${W:?worktree}
ROOT=${ROOT:?FLEDGE_ROOT with the plugins built from the worktree}
BUILD=${BUILD:-/tmp/fledge-bench-build-post}
OUT=${OUT:-/workspace/fledge-bench}
export FLEDGE_ROOT=$ROOT
BIN_CSV=$OUT/post-binary.csv
CTL_CSV=$OUT/post-json-control.csv
LOG=$OUT/post-run.log
WORKDIR=${WORKDIR:-/tmp/fledge-bench-work-post}
BENCH=$BUILD/storage_ingest_bench
mkdir -p "$WORKDIR"
touch "$OUT/BENCH_RUNNING"
trap 'rm -f "$OUT/BENCH_RUNNING"' EXIT

echo "Post-change matrix starting $(date -Is) tree=$(git -C "$W" rev-parse --short HEAD)" | tee -a "$LOG"
for plugin in sqlitelb sqlite; do
  for payload in small large; do
    for batch in 1 10 100 1000 10000; do
      for run in 1 2 3; do
        timeout_s=180
        if [[ $payload == large && $batch -ge 10000 ]]; then
          timeout_s=300
        fi
        for fmt in binary json; do
          csv=$BIN_CSV; path=binary
          if [[ $fmt == json ]]; then csv=$CTL_CSV; path=json; fi
          echo "=== $(date -Is) $path $plugin $payload batch=$batch run=$run ===" | tee -a "$LOG"
          timeout "$timeout_s" "$BENCH" \
            --plugin "$plugin" --payload "$payload" --batch "$batch" \
            --format "$fmt" --phase post --path "$path" --run "$run" \
            --csv "$csv" --workdir "$WORKDIR" \
            --min-seconds 3 --min-appends 10 \
            --warmup-seconds 0.5 --warmup-appends 2 \
            --timeout "$((timeout_s - 20))" \
            --scripts-root "$W" \
            >> "$LOG" 2>&1 || echo "FAIL $path $plugin $payload batch=$batch run=$run exit=$?" | tee -a "$LOG"
        done
      done
    done
  done
done
echo "Post-change matrix done $(date -Is)" | tee -a "$LOG"
