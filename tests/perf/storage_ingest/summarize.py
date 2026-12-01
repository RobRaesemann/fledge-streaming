#!/usr/bin/env python3
"""Median table per cell from storage ingest benchmark CSV files.

    summarize.py [--title T] [--hardware] [--method FILE] [--all-columns] CSV [CSV ...] > out.md

A cell is (phase, path, plugin, payload, batch). Medians are taken over the
runs with status OK; runs with any other status are counted and listed.
Python 3 standard library only.
"""
import argparse
import csv
import os
import platform
import statistics
import sys
from collections import OrderedDict

# (csv column, table heading, format)
MAIN = [
    ("readings_per_s", "readings/s", "{:,.0f}"),
    ("p50_ms", "p50 ms", "{:.3f}"),
    ("p99_ms", "p99 ms", "{:.3f}"),
    ("max_ms", "max ms", "{:.2f}"),
    ("client_cpu_us_per_reading", "client CPU us/rdg", "{:.2f}"),
    ("server_cpu_us_per_reading", "server CPU us/rdg", "{:.2f}"),
    ("body_bytes_per_reading", "body B/rdg", "{:.1f}"),
    ("wire_bytes_per_reading", "wire B/rdg", "{:.1f}"),
    ("encode_us_per_reading", "encode us/rdg", "{:.3f}"),
    ("server_handler_us_per_reading", "handler us/rdg", "{:.2f}"),
    ("server_decode_us_per_reading", "decode us/rdg", "{:.3f}"),
    ("server_reencode_us_per_reading", "re-encode us/rdg", "{:.3f}"),
    ("plugin_us_per_reading", "plugin us/rdg", "{:.2f}"),
    ("json_parse_us_per_reading", "JSON parse us/rdg", "{:.3f}"),
]


def number(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def median(rows, column):
    values = [number(r.get(column)) for r in rows]
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def show(value, fmt):
    return "NA" if value is None else fmt.format(value)


def note_value(row, key):
    for part in (row.get("notes") or "").split(";"):
        if part.startswith(key + "="):
            return part[len(key) + 1:]
    return None


def hardware():
    lines = []
    model, cores = "unknown CPU", os.cpu_count()
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    model = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    mem = "?"
    try:
        with open("/proc/meminfo") as f:
            kb = int(f.readline().split()[1])
            mem = "{:.1f} GiB".format(kb / 1048576.0)
    except (OSError, ValueError, IndexError):
        pass
    hyper = ""
    try:
        with open("/sys/hypervisor/type") as f:
            hyper = f.read().strip()
    except OSError:
        try:
            with open("/proc/cpuinfo") as f:
                if " hypervisor" in f.read():
                    hyper = "virtual machine"
        except OSError:
            pass
    lines.append("- CPU: {} x {}{}".format(cores, model, " (" + hyper + ")" if hyper else ""))
    lines.append("- Memory: " + mem)
    lines.append("- Kernel: {} {}".format(platform.system(), platform.release()))
    try:
        with open("/etc/os-release") as f:
            for line in f:
                if line.startswith("PRETTY_NAME="):
                    lines.append("- OS: " + line.split("=", 1)[1].strip().strip('"'))
    except OSError:
        pass
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("csv", nargs="+")
    ap.add_argument("--title", default="Storage ingest benchmark")
    ap.add_argument("--hardware", action="store_true", help="add a section describing this machine")
    ap.add_argument("--method", help="markdown file appended as the method section")
    ap.add_argument("--all-columns", action="store_true", help="keep columns that are NA in every cell")
    args = ap.parse_args()

    rows = []
    for name in args.csv:
        with open(name, newline="") as f:
            for row in csv.DictReader(f):
                if row.get("phase") == "phase":     # repeated header
                    continue
                rows.append(row)
    cells = OrderedDict()
    for row in rows:
        key = (row["phase"], row["path"], row["plugin"], row["payload"], int(row["batch"]))
        cells.setdefault(key, []).append(row)

    out = ["# " + args.title, ""]
    out.append("Source: " + ", ".join("`{}`".format(os.path.basename(n)) for n in args.csv)
               + " ({} runs, {} cells).".format(len(rows), len(cells)))
    stamps = sorted(v for v in (note_value(r, "utc") for r in rows) if v)
    loads = [number(note_value(r, "load1")) for r in rows]
    loads = [v for v in loads if v is not None]
    if stamps:
        out.append("Runs from {} to {}.".format(stamps[0], stamps[-1]))
    if loads:
        out.append("1 minute load average at the start of each run: min {:.2f}, median {:.2f}, max {:.2f}."
                   .format(min(loads), statistics.median(loads), max(loads)))
    out.append("")
    if args.hardware:
        out += ["## Hardware", ""] + hardware() + [""]

    summary = []
    for key, runs in cells.items():
        ok = [r for r in runs if r["status"] == "OK"]
        summary.append((key, runs, ok, {c: median(ok, c) for c, _, _ in MAIN}))
    columns = [m for m in MAIN
               if args.all_columns or any(s[3][m[0]] is not None for s in summary)]

    out += ["## Medians per cell", "",
            "Median of the OK runs. `ok` is OK runs / all runs; `spread` is (max - min) / median of readings/s "
            "over the OK runs; `rows` says whether every OK run found exactly the acknowledged rows in the database.",
            ""]
    head = ["path", "plugin", "payload", "batch", "ok", "rows"] + [h for _, h, _ in columns] + ["spread", "content type"]
    if len({k[0] for k in cells}) > 1:
        head.insert(0, "phase")
    out.append("| " + " | ".join(head) + " |")
    out.append("|" + "|".join(["---"] * len(head)) + "|")
    for key, runs, ok, med in summary:
        rates = [number(r["readings_per_s"]) for r in ok]
        rates = [v for v in rates if v is not None]
        spread = "NA"
        if rates and statistics.median(rates) > 0:
            spread = "{:.0f}%".format((max(rates) - min(rates)) * 100.0 / statistics.median(rates))
        verified = "NA" if not ok else ("yes" if all(r["rows_verified"] == "yes" for r in ok) else "NO")
        ctypes = sorted({r["content_type"] for r in ok}) or ["NA"]
        line = [key[1], key[2], key[3], str(key[4]), "{}/{}".format(len(ok), len(runs)), verified]
        line += [show(med[c], f) for c, _, f in columns]
        line += [spread, " ".join(ctypes)]
        if len(head) == len(line) + 1:
            line.insert(0, key[0])
        out.append("| " + " | ".join(line) + " |")
    out.append("")

    bad = [r for r in rows if r["status"] != "OK"]
    out += ["## Runs that did not finish OK", ""]
    if not bad:
        out.append("None.")
    else:
        out.append("| path | plugin | payload | batch | run | status | readings | detail |")
        out.append("|---|---|---|---|---|---|---|---|")
        for r in bad:
            keep = [p for p in (r.get("notes") or "").split(";")
                    if p.split("=")[0] in ("watchdog", "db_rows", "expected_rows", "server_first_error",
                                           "client_first_error", "tables", "watchdog_s")
                    or p.startswith(("appends_done", "blocked_in", "server_stream", "outer_timeout",
                                     "stream_not", "server exited", "server:"))]
            out.append("| {} | {} | {} | {} | {} | {} | {} | {} |".format(
                r["path"], r["plugin"], r["payload"], r["batch"], r["run"], r["status"],
                r["readings"], "; ".join(keep).replace("|", "/")))
    out.append("")

    if args.method:
        with open(args.method) as f:
            out.append(f.read().rstrip())
        out.append("")
    sys.stdout.write("\n".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
