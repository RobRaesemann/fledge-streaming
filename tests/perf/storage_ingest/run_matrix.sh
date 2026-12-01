#!/usr/bin/env bash
#
# Driver for the storage ingest benchmark. One row is appended to the CSV as
# each run finishes (the benchmark executable writes the row itself).
#
#   run_matrix.sh matrix     closed loop matrix over plugins x payloads x batches
#   run_matrix.sh stream     old TCP stream reference (small payload, batch <= 1000)
#   run_matrix.sh sustained  one long fixed duration run with per interval rows
#
# Everything is set with environment variables:
#
#   BENCH_BUILD   build directory holding the executables (/tmp/fledge-bench-build)
#   FLEDGE_ROOT   built Fledge tree the plugins are loaded from (required)
#   OUT           CSV file to append to (required)
#   PHASE         phase column (dev)            FORMAT   json|binary (json)
#   PLUGINS       "sqlitelb sqlite"             PAYLOADS "small large"
#   BATCHES       "1 10 100 1000 10000"         RUNS     5
#   RUNS_SLOW     3   runs for the slow cells (large payload with batch >= 10000)
#   MIN_SECONDS   3   MIN_APPENDS 10   TIMEOUT 120   STREAM_TIMEOUT 60
#   STREAM_RETRY_TIMEOUT 15  watchdog for the remaining runs of a stream cell
#                            once one run of that cell has hung
#   MARKER        file that exists while measuring (e.g. .../BENCH_RUNNING)
#   WORKDIR       per run database directories (/tmp/fledge-bench-work)
#   EXTRA         extra arguments passed to every run
#   sustained:    PLUGIN, PAYLOAD, BATCH, DURATION (300 s), RATE (0 = flat out),
#                 INTERVAL (5), INTERVAL_CSV (default ${OUT%.csv}-intervals.csv)
#
set -u

mode=${1:-}
BENCH_BUILD=${BENCH_BUILD:-/tmp/fledge-bench-build}
PHASE=${PHASE:-dev}
FORMAT=${FORMAT:-json}
PLUGINS=${PLUGINS:-sqlitelb sqlite}
PAYLOADS=${PAYLOADS:-small large}
BATCHES=${BATCHES:-1 10 100 1000 10000}
RUNS=${RUNS:-5}
RUNS_SLOW=${RUNS_SLOW:-3}
MIN_SECONDS=${MIN_SECONDS:-3}
MIN_APPENDS=${MIN_APPENDS:-10}
TIMEOUT=${TIMEOUT:-120}
STREAM_TIMEOUT=${STREAM_TIMEOUT:-60}
STREAM_RETRY_TIMEOUT=${STREAM_RETRY_TIMEOUT:-15}
WORKDIR=${WORKDIR:-/tmp/fledge-bench-work}
EXTRA=${EXTRA:-}
MARKER=${MARKER:-}

die() { echo "run_matrix.sh: $*" >&2; exit 64; }

case "$mode" in
	matrix|stream|sustained) ;;
	*) sed -n '2,27p' "$0"; exit 64 ;;
esac
[ -n "${FLEDGE_ROOT:-}" ] || die "FLEDGE_ROOT is not set"
[ -n "${OUT:-}" ] || die "OUT (the CSV file) is not set"
export FLEDGE_ROOT
BENCH=$BENCH_BUILD/storage_ingest_bench
STREAM=$BENCH_BUILD/storage_ingest_bench_stream
[ -x "$BENCH" ] || die "$BENCH not found, build the harness first (see README.md)"
mkdir -p "$(dirname "$OUT")" "$WORKDIR"

child=
cleanup() {
	# the benchmark kills its own server child; make sure nothing is left
	[ -n "$child" ] && kill -KILL "$child" 2>/dev/null
	[ -n "$MARKER" ] && rm -f "$MARKER"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
[ -n "$MARKER" ] && date -Is > "$MARKER"

# Must match CSV_HEADER in bench.cpp; only used when a run had to be killed
CSV_HEADER=phase,path,plugin,payload,batch,run,status,readings,appends,duration_s,readings_per_s,p50_ms,p99_ms,max_ms,client_cpu_us_per_reading,server_cpu_us_per_reading,body_bytes_per_reading,wire_bytes_per_reading,encode_us_per_reading,server_handler_us_per_reading,server_decode_us_per_reading,server_reencode_us_per_reading,plugin_us_per_reading,json_parse_us_per_reading,content_type,rows_verified,notes
last_status=
# run_one <executable> <outer timeout> args...
run_one() {
	local exe=$1 outer=$2
	shift 2
	echo "=== $(date -Is) $(basename "$exe") $*"
	# The executable has its own watchdog; this outer limit only catches a
	# harness that fails to stop itself.
	# shellcheck disable=SC2086
	timeout -s KILL "$outer" "$exe" --csv "$OUT" --workdir "$WORKDIR" --phase "$PHASE" "$@" $EXTRA \
		> "$WORKDIR/last-run.out" 2>&1 &
	child=$!
	wait "$child"
	local rc=$?
	child=
	last_status=$(tail -n 1 "$WORKDIR/last-run.out" | cut -d, -f7)
	echo "    exit=$rc $(tail -n 1 "$WORKDIR/last-run.out" | cut -d, -f7-14)"
	if [ $rc -ge 124 ]; then
		# killed from outside: the run wrote no row, record one
		echo "    harness did not stop by itself, recording HARNESS_KILLED"
		[ -s "$OUT" ] || printf '%s\n' "$CSV_HEADER" >> "$OUT"
		last_status=HARNESS_KILLED
		printf '%s\n' "$PHASE,$KILL_PATH,$KILL_PLUGIN,$KILL_PAYLOAD,$KILL_BATCH,$KILL_RUN,HARNESS_KILLED,0,0,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,NA,no,outer_timeout=${outer}s" >> "$OUT"
	fi
}

case "$mode" in
matrix)
	for plugin in $PLUGINS; do
	for payload in $PAYLOADS; do
	for batch in $BATCHES; do
		runs=$RUNS
		if [ "$payload" = large ] && [ "$batch" -ge 10000 ] && [ "$RUNS_SLOW" -lt "$runs" ]; then
			runs=$RUNS_SLOW
		fi
		for run in $(seq 1 "$runs"); do
			KILL_PATH=$FORMAT KILL_PLUGIN=$plugin KILL_PAYLOAD=$payload KILL_BATCH=$batch KILL_RUN=$run
			run_one "$BENCH" $((TIMEOUT + 60)) --plugin "$plugin" --payload "$payload" \
				--batch "$batch" --run "$run" --format "$FORMAT" \
				--min-seconds "$MIN_SECONDS" --min-appends "$MIN_APPENDS" --timeout "$TIMEOUT"
		done
	done
	done
	done
	;;
stream)
	[ -x "$STREAM" ] || die "$STREAM not found"
	PAYLOADS=small
	[ "$RUNS" -gt 3 ] && RUNS=3
	for plugin in $PLUGINS; do
	for batch in $BATCHES; do
		if [ "$batch" -ge 10000 ]; then
			echo "skipping stream batch $batch: a block of 10000 readings is a known hang"
			continue
		fi
		# stream_ref: the client exactly as ENABLE_STREAMING=1 behaves, flat out.
		# stream_ref_sync: the harness waits for the server after every append.
		for sync in 0 1; do
			path=stream_ref
			[ $sync = 1 ] && path=stream_ref_sync
			t=$STREAM_TIMEOUT
			for run in $(seq 1 "$RUNS"); do
				KILL_PATH=$path KILL_PLUGIN=$plugin KILL_PAYLOAD=small KILL_BATCH=$batch KILL_RUN=$run
				run_one "$STREAM" $((t + 60)) --plugin "$plugin" --payload small \
					--batch "$batch" --run "$run" --path "$path" --stream-sync $sync \
					--min-seconds "$MIN_SECONDS" --min-appends "$MIN_APPENDS" --timeout "$t" \
					--notes "watchdog_s=$t"
				[ "$last_status" = HANG ] && t=$STREAM_RETRY_TIMEOUT
			done
		done
	done
	done
	;;
sustained)
	PLUGIN=${PLUGIN:-sqlitelb}
	PAYLOAD=${PAYLOAD:-small}
	BATCH=${BATCH:-100}
	DURATION=${DURATION:-300}
	RATE=${RATE:-0}
	INTERVAL=${INTERVAL:-5}
	INTERVAL_CSV=${INTERVAL_CSV:-${OUT%.csv}-intervals.csv}
	KILL_PATH=$FORMAT KILL_PLUGIN=$PLUGIN KILL_PAYLOAD=$PAYLOAD KILL_BATCH=$BATCH KILL_RUN=1
	run_one "$BENCH" $((DURATION + TIMEOUT + 120)) --plugin "$PLUGIN" --payload "$PAYLOAD" \
		--batch "$BATCH" --run 1 --format "$FORMAT" --timeout "$TIMEOUT" \
		--sustain-seconds "$DURATION" --rate "$RATE" \
		--interval-seconds "$INTERVAL" --interval-csv "$INTERVAL_CSV"
	echo "intervals: $INTERVAL_CSV"
	;;
esac
echo "=== $(date -Is) done, results in $OUT"
