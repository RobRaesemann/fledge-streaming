#!/usr/bin/env bash
# 5 minute sustained runs, flat out (closed loop, one client thread), JSON and
# binary alternately, on a build of the changed tree. Per 5 s interval rows go
# to $OUT/sustain-<plugin>-intervals.csv, one summary row per run to $OUT/sustain.csv.
#
#   W=<worktree> ROOT=<FLEDGE_ROOT> BUILD=<harness build> OUT=<dir> \
#   PLUGINS="sqlitelb" PAYLOADS="small large" BATCH=1000 DURATION=300 run_sustain.sh
set -uo pipefail
W=${W:?worktree}
ROOT=${ROOT:?FLEDGE_ROOT}
BUILD=${BUILD:-/tmp/fledge-bench-build-post}
OUT=${OUT:-/workspace/fledge-bench}
PLUGINS=${PLUGINS:-sqlitelb}
PAYLOADS=${PAYLOADS:-small large}
BATCH=${BATCH:-1000}
DURATION=${DURATION:-300}
WORKDIR=${WORKDIR:-/tmp/fledge-bench-work-post}
export FLEDGE_ROOT=$ROOT
LOG=$OUT/sustain-run.log
mkdir -p "$WORKDIR"
touch "$OUT/BENCH_RUNNING"
trap 'rm -f "$OUT/BENCH_RUNNING"' EXIT
for plugin in $PLUGINS; do
  for payload in $PAYLOADS; do
    for fmt in json binary; do
      echo "=== $(date -Is) sustain $fmt $plugin $payload batch=$BATCH ${DURATION}s ===" | tee -a "$LOG"
      timeout $((DURATION + 240)) "$BUILD/storage_ingest_bench" \
        --plugin "$plugin" --payload "$payload" --batch "$BATCH" \
        --format "$fmt" --phase sustain --path "$fmt" --run 1 \
        --csv "$OUT/sustain.csv" --interval-csv "$OUT/sustain-$plugin-intervals.csv" \
        --workdir "$WORKDIR" --sustain-seconds "$DURATION" --interval-seconds 5 \
        --warmup-seconds 0.5 --warmup-appends 2 --timeout $((DURATION + 200)) \
        --scripts-root "$W" >> "$LOG" 2>&1
      rc=$?
      [ $rc -ne 0 ] && echo "FAIL sustain $fmt $plugin $payload exit=$rc" | tee -a "$LOG"
    done
  done
done
echo "sustain done $(date -Is)" | tee -a "$LOG"
