#!/usr/bin/env bash
# Official JSON baseline (and cheap old-stream reference) BEFORE product ingest-path changes.
set -euo pipefail
export FLEDGE_ROOT=/workspace/t3-projects/fledge
BUILD=/tmp/fledge-bench-build-official
OUT=/workspace/fledge-bench
CSV=$OUT/baseline-json.csv
STREAM_CSV=$OUT/baseline-stream-ref.csv
LOG=$OUT/baseline-run.log
WORKDIR=/tmp/fledge-bench-work-official
BENCH=$BUILD/storage_ingest_bench
STREAM=$BUILD/storage_ingest_bench_stream
mkdir -p "$WORKDIR"
cd "$BUILD"

run_one() {
  local bin=$1 csv=$2 phase=$3 path=$4 plugin=$5 payload=$6 batch=$7 run=$8 extra=${9:-}
  echo "=== $(date -Is) $path $plugin $payload batch=$batch run=$run ===" | tee -a "$LOG"
  # shellcheck disable=SC2086
  timeout 300 "$bin" \
    --plugin "$plugin" --payload "$payload" --batch "$batch" \
    --format json --phase "$phase" --path "$path" --run "$run" \
    --csv "$csv" --workdir "$WORKDIR" \
    --min-seconds 3 --min-appends 10 \
    --warmup-seconds 0.5 --warmup-appends 2 \
    --timeout 180 \
    --scripts-root "$FLEDGE_ROOT" \
    $extra \
    >> "$LOG" 2>&1 || echo "FAIL path=$path plugin=$plugin payload=$payload batch=$batch run=$run exit=$?" | tee -a "$LOG"
}

echo "Official JSON baseline starting $(date -Is)" | tee -a "$LOG"

# 3 measured runs (5 would be slow for large/10000). Median later.
for plugin in sqlitelb sqlite; do
  for payload in small large; do
    for batch in 1 10 100 1000 10000; do
      for run in 1 2 3; do
        timeout_s=180
        # large x 10000 can take ~40s of measured time plus warmup
        if [[ $payload == large && $batch -ge 10000 ]]; then
          timeout_s=300
        fi
        echo "=== $(date -Is) json $plugin $payload batch=$batch run=$run ===" | tee -a "$LOG"
        timeout "$timeout_s" "$BENCH" \
          --plugin "$plugin" --payload "$payload" --batch "$batch" \
          --format json --phase baseline --path json --run "$run" \
          --csv "$CSV" --workdir "$WORKDIR" \
          --min-seconds 3 --min-appends 10 \
          --warmup-seconds 0.5 --warmup-appends 2 \
          --timeout "$((timeout_s - 20))" \
          --scripts-root "$FLEDGE_ROOT" \
          >> "$LOG" 2>&1 || echo "FAIL json $plugin $payload batch=$batch run=$run exit=$?" | tee -a "$LOG"
      done
    done
  done
done

echo "JSON matrix done $(date -Is)" | tee -a "$LOG"

# Old stream reference: safe sizes only (not 10000, not large)
if [[ -x $STREAM ]]; then
  echo "Old stream reference starting $(date -Is)" | tee -a "$LOG"
  for plugin in sqlitelb sqlite; do
    for batch in 1 10 100 1000; do
      for run in 1 2 3; do
        echo "=== $(date -Is) stream_ref $plugin small batch=$batch run=$run ===" | tee -a "$LOG"
        timeout 90 "$STREAM" \
          --plugin "$plugin" --payload small --batch "$batch" \
          --format json --phase baseline --path stream_ref --run "$run" \
          --csv "$STREAM_CSV" --workdir "$WORKDIR" \
          --min-seconds 3 --min-appends 10 \
          --warmup-seconds 0.5 --warmup-appends 2 \
          --timeout 60 --stream-sync 1 \
          --scripts-root "$FLEDGE_ROOT" \
          >> "$LOG" 2>&1 || echo "FAIL/SKIP stream_ref $plugin small batch=$batch run=$run exit=$?" | tee -a "$LOG"
      done
    done
  done
fi

echo "BASELINE_DONE $(date -Is)" | tee -a "$LOG"
