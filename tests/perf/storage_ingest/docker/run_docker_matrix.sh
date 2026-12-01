#!/usr/bin/env bash
#
# Three way storage ingest benchmark (json, binary-envelope, binary-direct;
# sqlitelb) under Docker CPU and memory limits, followed by the unconstrained
# host reference. One container per run, one container at a time; the bench
# client and the storage service (the forked server child of the benchmark
# executable) share the container and therefore its limits.
#
#   1. matrix in every config of $CONFIGS ("cpus:mem_g"), same cells, flags
#      and timeouts as ../run_post_change.sh, the three arms interleaved per run
#   2. sustained runs ($DURATION s, batch $SUSTAIN_BATCH) in $SUSTAIN_CORNERS,
#      then in the other configs while the projected total stays inside
#      $BUDGET_S (SUSTAIN_OTHERS=auto; "all" / "none" force the decision)
#   3. dockerd is stopped (only containers of this script are removed)
#   4. host reference: the same matrix and sustained runs without limits
#   5. $OUT/DOCKER_3WAY_DONE is written last
#
# The script is resumable: start it again with the same OUT and it skips every
# (config, arm, payload, batch, run) cell that already has a row in the result
# CSV or in the per run ledger, and never rewrites an existing file (it only
# appends to its own).
#
#   setsid nohup tests/perf/storage_ingest/docker/run_docker_matrix.sh </dev/null >/dev/null 2>&1 &
#
# Environment (defaults in brackets):
#   W        worktree [the one this script is in]
#   ROOT     FLEDGE_ROOT with the plugins built from W [$W/cmake_build/fledge_root]
#   BUILD    harness build directory [$W/cmake_build/bench]
#   OUT      result directory [/workspace/fledge-bench]; LOG [$OUT/docker-run.log]
#   CONFIGS, SUSTAIN_CORNERS, SUSTAIN_OTHERS, BUDGET_S, PAYLOADS, BATCHES,
#   RUNS, DURATION, SUSTAIN_BATCH, HOST (1 = run the host reference),
#   STOP_DOCKERD (1), WORKDIR, STAGE, IMAGE: see below.
#
# The benchmark binaries are not built in the image, see Dockerfile.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
W=${W:-$(git -C "$HERE" rev-parse --show-toplevel)}
ROOT=${ROOT:-$W/cmake_build/fledge_root}
BUILD=${BUILD:-$W/cmake_build/bench}
OUT=${OUT:-/workspace/fledge-bench}
LOG=${LOG:-$OUT/docker-run.log}
WORKDIR=${WORKDIR:-/tmp/fledge-bench3w-work}	# per run databases (host disk, bind mounted)
STAGE=${STAGE:-/tmp/fledge-bench3w-stage}	# per run row and cgroup side files
IMAGE=${IMAGE:-fledge-bench3w:trixie}
LABEL=fledge-bench3w
CONFIGS=${CONFIGS:-2:4 2:6 2:8 4:4 4:6 4:8}
SUSTAIN_CORNERS=${SUSTAIN_CORNERS:-2:4 4:8}
SUSTAIN_OTHERS=${SUSTAIN_OTHERS:-auto}		# auto | all | none
BUDGET_S=${BUDGET_S:-25200}			# 7 hours for the whole run
PLUGIN=sqlitelb
ARMS="json binary-envelope binary-direct"
PAYLOADS=${PAYLOADS:-small large}
BATCHES=${BATCHES:-1 10 100 1000 10000}
RUNS=${RUNS:-3}
DURATION=${DURATION:-300}
SUSTAIN_BATCH=${SUSTAIN_BATCH:-1000}
HOST=${HOST:-1}
STOP_DOCKERD=${STOP_DOCKERD:-1}
# Estimates for the projection, from the smoke run (seconds of wall time)
MATRIX_RUN_EST_S=${MATRIX_RUN_EST_S:-9}		# one matrix run, container included
SUSTAIN_OVERHEAD_S=${SUSTAIN_OVERHEAD_S:-40}	# per sustained run on top of DURATION

BENCH=$BUILD/storage_ingest_bench
WRAP=$HERE/in_container.sh
SQLITE_CLI=$(command -v sqlite3)
STATE=$OUT/docker-run.state
DONE=$OUT/DOCKER_3WAY_DONE
HOST_LEDGER=$OUT/host-3way-ledger.csv
CSV_HEAD="phase,path,plugin,payload,batch,run,status,readings,appends,duration_s,readings_per_s,p50_ms,p99_ms,max_ms,client_cpu_us_per_reading,server_cpu_us_per_reading,body_bytes_per_reading,wire_bytes_per_reading,encode_us_per_reading,server_handler_us_per_reading,server_decode_us_per_reading,server_reencode_us_per_reading,plugin_us_per_reading,json_parse_us_per_reading,content_type,rows_verified,notes"
CG_KEYS="nr_periods nr_throttled throttled_usec usage_usec mem_oom mem_oom_kill mem_peak mem_current"

mkdir -p "$OUT" "$WORKDIR" "$STAGE"
if [[ $LOG != - ]]; then exec >>"$LOG" 2>&1; fi
log() { echo "$(date -Is) $*"; }

exec 9>"$OUT/docker-run.lock"
if ! flock -n 9; then log "another run_docker_matrix.sh holds $OUT/docker-run.lock, leaving"; exit 1; fi
if [[ -e $DONE ]]; then log "$DONE exists, nothing to do"; exit 0; fi
for f in "$BENCH" "$WRAP" "$SQLITE_CLI" "$ROOT/plugins/storage/$PLUGIN"; do
	[[ -e $f ]] || { log "missing $f"; exit 1; }
done

# ---- state: first start and the measuring time so far (survives restarts) ----
START_ISO=$(date -Is); ACTIVE_S=0
if [[ -r $STATE ]]; then
	START_ISO=$(sed -n 's/^START_ISO=//p' "$STATE")
	ACTIVE_S=$(sed -n 's/^ACTIVE_S=//p' "$STATE")
fi
save_state() { printf 'START_ISO=%s\nACTIVE_S=%s\n' "$START_ISO" "$ACTIVE_S" > "$STATE.tmp" && mv "$STATE.tmp" "$STATE"; }
save_state
touch "$OUT/DOCKER_3WAY_RUNNING"
CURRENT=""; DOCKER_UP=0
cleanup()
{
	trap - EXIT INT TERM
	[[ -n $CURRENT ]] && sudo docker rm -f "$CURRENT" >/dev/null 2>&1
	# dockerd never outlives this script, however it ends
	[[ $DOCKER_UP == 1 && $STOP_DOCKERD == 1 ]] && stop_dockerd
	rm -f "$OUT/DOCKER_3WAY_RUNNING"
}
trap cleanup EXIT
trap 'log "signal, leaving"; exit 130' INT TERM

hostmem() { free -m | awk '/^Mem:/ { print $4 "," $7 }'; }	# free,available MB
kv() { sed -n "s/^$1=//p" "$2" 2>/dev/null | head -1; }
append_rows()	# <staged csv> <final csv> <header>: append the data rows
{
	[[ -s $1 ]] || return 1
	[[ -e $2 ]] || echo "$3" > "$2"
	grep -v "^${3%%,*}," "$1" >> "$2"
}
cell_done()	# <result csv> <phase> <ledger> <ledger key>
{
	[[ -r $1 ]] && grep -q "^$2,$ARM,$PLUGIN,$PAYLOAD,$BATCH,$RUN," "$1" && return 0
	[[ -r $3 ]] && grep -q "^$4," "$3" && return 0
	return 1
}

# Arguments of one run. Globals: KIND ARM PAYLOAD BATCH RUN; sets ARGS, TMO
bench_args()	# <phase> <csv> <interval csv>
{
	local fmt=binary
	[[ $ARM == json ]] && fmt=json
	ARGS=(--plugin "$PLUGIN" --payload "$PAYLOAD" --batch "$BATCH" --format "$fmt"
	      --phase "$1" --path "$ARM" --run "$RUN" --csv "$2" --workdir "$WORKDIR"
	      --warmup-seconds 0.5 --warmup-appends 2 --scripts-root "$W")
	if [[ $KIND == sustain ]]; then
		TMO=$((DURATION + 240))
		ARGS+=(--interval-csv "$3" --sustain-seconds "$DURATION" --interval-seconds 5
		       --timeout $((DURATION + 200)))
	else
		TMO=180
		[[ $PAYLOAD == large && $BATCH -ge 10000 ]] && TMO=300
		ARGS+=(--min-seconds 3 --min-appends 10 --timeout $((TMO - 20)))
	fi
}

# ---- Docker ----
start_dockerd()
{
	DOCKER_UP=1
	if ! sudo docker info >/dev/null 2>&1; then
		log "starting dockerd"
		sudo bash -c 'nohup /usr/sbin/dockerd >/tmp/dockerd.log 2>&1 &'
		for _ in $(seq 60); do sudo docker info >/dev/null 2>&1 && break; sleep 1; done
	fi
	sudo docker info >/dev/null 2>&1 || { log "dockerd does not answer, see /tmp/dockerd.log"; exit 1; }
	local stale
	stale=$(sudo docker ps -aq --filter "label=$LABEL")
	[[ -n $stale ]] && { log "removing stale containers of this script: $stale"; sudo docker rm -f $stale >/dev/null; }
	if ! sudo docker image inspect "$IMAGE" >/dev/null 2>&1; then
		log "building $IMAGE"
		sudo docker build -t "$IMAGE" "$HERE" || { log "image build failed"; exit 1; }
	fi
	log "docker: $(sudo docker info --format 'server={{.ServerVersion}} cgroup=v{{.CgroupVersion}} driver={{.CgroupDriver}} storage={{.Driver}}') image=$(sudo docker image inspect -f '{{.Id}}' "$IMAGE")"
}
stop_dockerd()
{
	local mine others
	mine=$(sudo docker ps -aq --filter "label=$LABEL" 2>/dev/null)
	[[ -n $mine ]] && sudo docker rm -f $mine >/dev/null
	others=$(sudo docker ps -q 2>/dev/null)
	if [[ -n $others ]]; then
		log "WARNING: containers of somebody else are running ($others), dockerd left running"
		return
	fi
	DOCKER_UP=0
	log "stopping dockerd"
	sudo pkill -x dockerd
	for _ in $(seq 30); do pgrep -x dockerd >/dev/null || pgrep -x containerd >/dev/null || break; sleep 1; done
	if pgrep -a -x 'dockerd|containerd' ; then
		log "WARNING: dockerd/containerd still running (listed above)"
	else
		log "dockerd and containerd are gone"
	fi
}

# One run in a fresh container. Globals: C M CFG KIND ARM PAYLOAD BATCH RUN
docker_cell()
{
	local base=$OUT/docker-${C}c-${M}g phase csv icsv ledger
	ledger=$base-cgroup.csv
	if [[ $KIND == sustain ]]; then
		phase=sustain-docker-$CFG; csv=$base-sustain.csv; icsv=$base-sustain-intervals.csv
	else
		phase=docker-$CFG; csv=$base-matrix.csv; icsv=
	fi
	cell_done "$csv" "$phase" "$ledger" "$CFG,$KIND,$ARM,$PAYLOAD,$BATCH,$RUN" && return 0

	local name=fb3w-$CFG-$KIND-$ARM-$PAYLOAD-$BATCH-$RUN
	local stage=$STAGE/$name
	rm -rf "$stage"; mkdir -p "$stage"
	bench_args "$phase" /stage/row.csv /stage/intervals.csv
	local env=(-e "FLEDGE_ROOT=$ROOT") mounts=(-v "$W:$W:ro" -v "$WORKDIR:$WORKDIR" -v "$stage:/stage"
		-v "$SQLITE_CLI:/usr/local/bin/sqlite3:ro")
	[[ $ARM == binary-envelope ]] && env+=(-e FLEDGE_BINARY_DIRECT=0)
	[[ $BUILD/ != "$W"/* ]] && mounts+=(-v "$BUILD:$BUILD:ro")
	[[ $ROOT/ != "$W"/* ]] && mounts+=(-v "$ROOT:$ROOT:ro")
	local mem; mem=$(hostmem)
	local t0 start; start=$(date -Is); t0=$(date +%s)
	echo "=== $start docker $CFG $KIND $ARM $PLUGIN $PAYLOAD batch=$BATCH run=$RUN host_free_mb,avail_mb=$mem ==="
	CURRENT=$name
	sudo timeout -k 10 $((TMO + 90)) docker run --name "$name" --label "$LABEL=1" \
		--cpus "$C" --memory "${M}g" --memory-swap "${M}g" \
		--network none --user "$(id -u):$(id -g)" -w "$WORKDIR" \
		"${mounts[@]}" "${env[@]}" "$IMAGE" \
		"$WRAP" /stage/cgroup.env "$TMO" "$BENCH" "${ARGS[@]}"
	local rc=$?
	local insp oomk dexit
	insp=$(sudo docker inspect -f '{{.State.OOMKilled}} {{.State.ExitCode}}' "$name" 2>/dev/null)
	oomk=${insp%% *}; dexit=${insp##* }
	sudo docker rm -f "$name" >/dev/null 2>&1
	CURRENT=""
	local wall=$(( $(date +%s) - t0 ))
	if [[ -z $insp || ( ! -e $stage/cgroup.env && ( $rc == 125 || $rc == 126 || $rc == 127 ) ) ]]; then
		log "docker could not run the container (exit=$rc), stopping; start the script again to resume"
		exit 1
	fi
	local status=NOROW rps=
	if append_rows "$stage/row.csv" "$csv" "$CSV_HEAD"; then
		status=$(tail -1 "$stage/row.csv" | cut -d, -f7); rps=$(tail -1 "$stage/row.csv" | cut -d, -f11)
	fi
	[[ -n $icsv && -s $stage/intervals.csv ]] && append_rows "$stage/intervals.csv" "$icsv" "$(head -1 "$stage/intervals.csv")"
	local side=$stage/cgroup.env line k
	if [[ ! -e $ledger ]]; then
		line="config,kind,arm,payload,batch,run,cpus,mem_g,start,wall_s,exit_code,docker_exit_code,docker_oom_killed,status,readings_per_s,cpu_max,memory_max,memory_swap_max"
		for k in $CG_KEYS; do line+=",${k}_before,${k}_after"; done
		echo "$line,host_free_mb,host_avail_mb" > "$ledger"
	fi
	line="$CFG,$KIND,$ARM,$PAYLOAD,$BATCH,$RUN,$C,$M,$start,$wall,$rc,$dexit,$oomk,$status,$rps,$(kv cpu_max "$side"),$(kv memory_max "$side"),$(kv memory_swap_max "$side")"
	for k in $CG_KEYS; do line+=",$(kv "${k}_before" "$side"),$(kv "${k}_after" "$side")"; done
	echo "$line,$mem" >> "$ledger"
	local oomn; oomn=$(kv mem_oom_kill_after "$side")
	if [[ $rc != 0 || $status != OK || $oomk == true || ${oomn:-0} != 0 ]]; then
		echo "FAIL docker $CFG $KIND $ARM $PAYLOAD batch=$BATCH run=$RUN exit=$rc docker_exit=$dexit OOMKilled=$oomk oom_kill=${oomn:-NA} status=$status"
	fi
	echo "--- $CFG $KIND $ARM $PAYLOAD batch=$BATCH run=$RUN: status=$status r/s=$rps wall=${wall}s throttled=$(kv nr_throttled_after "$side")/$(kv nr_periods_after "$side") mem_peak=$(kv mem_peak_after "$side")"
	rm -rf "$stage"
	ACTIVE_S=$((ACTIVE_S + wall)); save_state
}

# One run on the host, no limits. Globals: KIND ARM PAYLOAD BATCH RUN
host_cell()
{
	local phase csv icsv
	if [[ $KIND == sustain ]]; then
		phase=sustain; csv=$OUT/sustain-direct.csv; icsv=$OUT/sustain-direct-intervals.csv
	else
		phase=host; csv=$OUT/host-3way-matrix.csv; icsv=
	fi
	cell_done "$csv" "$phase" "$HOST_LEDGER" "host,$KIND,$ARM,$PAYLOAD,$BATCH,$RUN" && return 0
	local stage=$STAGE/host-$KIND-$ARM-$PAYLOAD-$BATCH-$RUN
	rm -rf "$stage"; mkdir -p "$stage"
	bench_args "$phase" "$stage/row.csv" "$stage/intervals.csv"
	local direct=()
	[[ $ARM == binary-envelope ]] && direct=(FLEDGE_BINARY_DIRECT=0)
	local mem; mem=$(hostmem)
	local t0 start; start=$(date -Is); t0=$(date +%s)
	echo "=== $start host $KIND $ARM $PLUGIN $PAYLOAD batch=$BATCH run=$RUN host_free_mb,avail_mb=$mem ==="
	env -u FLEDGE_BINARY_DIRECT FLEDGE_ROOT="$ROOT" "${direct[@]}" timeout "$TMO" "$BENCH" "${ARGS[@]}"
	local rc=$?
	local wall=$(( $(date +%s) - t0 )) status=NOROW rps=
	if append_rows "$stage/row.csv" "$csv" "$CSV_HEAD"; then
		status=$(tail -1 "$stage/row.csv" | cut -d, -f7); rps=$(tail -1 "$stage/row.csv" | cut -d, -f11)
	fi
	[[ -n $icsv && -s $stage/intervals.csv ]] && append_rows "$stage/intervals.csv" "$icsv" "$(head -1 "$stage/intervals.csv")"
	[[ -e $HOST_LEDGER ]] || echo "config,kind,arm,payload,batch,run,start,wall_s,exit_code,status,readings_per_s,host_free_mb,host_avail_mb" > "$HOST_LEDGER"
	echo "host,$KIND,$ARM,$PAYLOAD,$BATCH,$RUN,$start,$wall,$rc,$status,$rps,$mem" >> "$HOST_LEDGER"
	[[ $rc != 0 || $status != OK ]] && echo "FAIL host $KIND $ARM $PAYLOAD batch=$BATCH run=$RUN exit=$rc status=$status"
	echo "--- host $KIND $ARM $PAYLOAD batch=$BATCH run=$RUN: status=$status r/s=$rps wall=${wall}s"
	rm -rf "$stage"
	ACTIVE_S=$((ACTIVE_S + wall)); save_state
}

matrix()	# <cell function>
{
	KIND=matrix
	for PAYLOAD in $PAYLOADS; do for BATCH in $BATCHES; do for RUN in $(seq "$RUNS"); do
		for ARM in $ARMS; do "$1"; done
	done; done; done
}
sustain()	# <cell function>
{
	KIND=sustain; BATCH=$SUSTAIN_BATCH; RUN=1
	for PAYLOAD in $PAYLOADS; do for ARM in $ARMS; do "$1"; done; done
}
setcfg() { C=${1%%:*}; M=${1##*:}; CFG=${C}c-${M}g; }

# ---- projection ----
np=$(wc -w <<<"$PAYLOADS"); nb=$(wc -w <<<"$BATCHES"); ncfg=$(wc -w <<<"$CONFIGS")
MATRIX_CFG_EST=$((np * nb * RUNS * 3 * MATRIX_RUN_EST_S))
SUSTAIN_CFG_EST=$((np * 3 * (DURATION + SUSTAIN_OVERHEAD_S)))
HOST_EST=0; [[ $HOST == 1 ]] && HOST_EST=$((MATRIX_CFG_EST + SUSTAIN_CFG_EST))
OTHERS=""
for c in $CONFIGS; do [[ " $SUSTAIN_CORNERS " == *" $c "* ]] || OTHERS+="$c "; done
ncorner=$(wc -w <<<"$SUSTAIN_CORNERS"); nother=$(wc -w <<<"$OTHERS")
proj_corners=$((ncfg * MATRIX_CFG_EST + ncorner * SUSTAIN_CFG_EST + HOST_EST))
proj_all=$((proj_corners + nother * SUSTAIN_CFG_EST))
log "run_docker_matrix.sh pid=$$ tree=$(git -C "$W" rev-parse --short HEAD) first_start=$START_ISO active_so_far=${ACTIVE_S}s out=$OUT"
log "configs: $CONFIGS; sustained corners: $SUSTAIN_CORNERS; others: ${OTHERS:-none} (SUSTAIN_OTHERS=$SUSTAIN_OTHERS)"
log "projection: matrix ${MATRIX_CFG_EST}s/config, sustained ${SUSTAIN_CFG_EST}s/config, host ${HOST_EST}s; corners only ${proj_corners}s, all configs ${proj_all}s, budget ${BUDGET_S}s"
if [[ $SUSTAIN_OTHERS == auto ]]; then
	if (( proj_all <= BUDGET_S )); then
		log "DECISION (projected): sustained runs in ALL configs fit the budget; checked again with the measured time before each one"
	else
		log "DECISION (projected): sustained runs in the corners only; the others are checked with the measured time before each one"
	fi
fi
log "host memory free,available MB: $(hostmem)"

# ---- Docker part ----
start_dockerd
for cfg in $CONFIGS; do
	setcfg "$cfg"
	log "config $CFG matrix: --cpus $C --memory ${M}g --memory-swap ${M}g; host memory free,available MB: $(hostmem)"
	matrix docker_cell
done
for cfg in $SUSTAIN_CORNERS; do
	setcfg "$cfg"
	log "config $CFG sustained (corner); host memory free,available MB: $(hostmem)"
	sustain docker_cell
done
SKIPPED=""
for cfg in $OTHERS; do
	setcfg "$cfg"
	need=$((ACTIVE_S + SUSTAIN_CFG_EST + HOST_EST))
	go=1
	[[ $SUSTAIN_OTHERS == none ]] && go=0
	[[ $SUSTAIN_OTHERS == auto && $need -gt $BUDGET_S ]] && go=0
	# a config that was started before a restart is finished
	[[ -e $OUT/docker-${C}c-${M}g-sustain.csv ]] && go=1
	if [[ $go == 1 ]]; then
		log "DECISION: sustained $CFG runs (active ${ACTIVE_S}s + ${SUSTAIN_CFG_EST}s + host ${HOST_EST}s = ${need}s, budget ${BUDGET_S}s); host memory free,available MB: $(hostmem)"
		sustain docker_cell
	else
		log "DECISION: sustained $CFG SKIPPED (active ${ACTIVE_S}s + ${SUSTAIN_CFG_EST}s + host ${HOST_EST}s = ${need}s, budget ${BUDGET_S}s, SUSTAIN_OTHERS=$SUSTAIN_OTHERS)"
		SKIPPED+="$CFG "
	fi
done
log "Docker part done"
[[ $STOP_DOCKERD == 1 ]] && stop_dockerd

# ---- host reference ----
if [[ $HOST == 1 ]]; then
	log "host reference matrix; host memory free,available MB: $(hostmem)"
	matrix host_cell
	log "host reference sustained; host memory free,available MB: $(hostmem)"
	sustain host_cell
fi

# ---- DONE marker, written last ----
{
	echo "three way storage ingest benchmark: Docker configs + host reference"
	echo "start=$START_ISO"
	echo "end=$(date -Is)"
	echo "measuring_seconds=$ACTIVE_S"
	echo "tree=$(git -C "$W" rev-parse HEAD)"
	echo "configs=$CONFIGS"
	echo "sustained_skipped=${SKIPPED:-none}"
	shopt -s nullglob
	runs=0; fails=0; ooms=0; detail=""
	for f in "$OUT"/docker-*c-*g-cgroup.csv; do
		while IFS=, read -r cfg kind arm payload batch run _ _ _ _ rc dexit oomk status _ _ _ _ _ _ _ _ _ _ _ _ _ _ _ okill _; do
			[[ $cfg == config ]] && continue
			runs=$((runs + 1))
			if [[ $rc == 137 || $dexit == 137 || $oomk == true || ( $okill != 0 && $okill != NA && -n $okill ) ]]; then
				ooms=$((ooms + 1)); detail+="OOM $cfg $kind $arm $payload batch=$batch run=$run exit=$rc OOMKilled=$oomk oom_kill=$okill status=$status"$'\n'
			elif [[ $rc != 0 || $status != OK ]]; then
				fails=$((fails + 1)); detail+="FAIL $cfg $kind $arm $payload batch=$batch run=$run exit=$rc status=$status"$'\n'
			fi
		done < "$f"
	done
	if [[ -r $HOST_LEDGER ]]; then
		while IFS=, read -r cfg kind arm payload batch run _ _ rc status _; do
			[[ $cfg == config ]] && continue
			runs=$((runs + 1))
			if [[ $rc != 0 || $status != OK ]]; then
				fails=$((fails + 1)); detail+="FAIL host $kind $arm $payload batch=$batch run=$run exit=$rc status=$status"$'\n'
			fi
		done < "$HOST_LEDGER"
	fi
	echo "runs=$runs failures=$fails ooms=$ooms"
	printf '%s' "$detail"
} > "$DONE.tmp"
mv -n "$DONE.tmp" "$DONE"
log "all done, $DONE written"
cat "$DONE"
