#!/bin/bash
# Runs inside the benchmark container as its first process:
#
#   in_container.sh <side file> <timeout seconds> <command...>
#
# Writes the cgroup limits and the cgroup counters before and after the
# command to the side file as key=value lines, and leaves with the exit status
# of the command. The container has its own cgroup namespace, so
# /sys/fs/cgroup is the cgroup of this container and nothing else.
side=$1; tmo=$2; shift 2
cg=/sys/fs/cgroup

one()	# file -> its content on one line, "NA" when unreadable
{
	if [ -r "$cg/$1" ]; then tr '\n' ' ' < "$cg/$1" | sed 's/ *$//'; else echo NA; fi
}
field()	# file key -> value of "key value" line, "NA" when absent
{
	local v
	v=$(awk -v k="$2" '$1 == k { print $2; f = 1 } END { if (!f) print "NA" }' "$cg/$1" 2>/dev/null)
	echo "${v:-NA}"
}
snap()	# suffix
{
	local k
	for k in nr_periods nr_throttled throttled_usec usage_usec; do
		echo "${k}_$1=$(field cpu.stat $k)"
	done
	echo "mem_oom_$1=$(field memory.events oom)"
	echo "mem_oom_kill_$1=$(field memory.events oom_kill)"
	echo "mem_peak_$1=$(one memory.peak)"
	echo "mem_current_$1=$(one memory.current)"
}

{
	echo "cpu_max=$(one cpu.max)"
	echo "memory_max=$(one memory.max)"
	echo "memory_swap_max=$(one memory.swap.max)"
	snap before
} > "$side"
timeout "$tmo" "$@"
rc=$?
{
	snap after
	echo "inner_exit=$rc"
} >> "$side"
exit $rc
