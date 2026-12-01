#!/usr/bin/env python3
"""Report for the sqlitelb three-way storage ingest benchmark (Docker limits + host).

Usage: report_docker.py [DATA_DIR]      (default /workspace/fledge-bench)

Reads (all optional except that nothing is shown for missing files):
  docker-<c>c-<m>g-matrix.csv, docker-<c>c-<m>g-cgroup.csv,
  docker-<c>c-<m>g-sustain.csv, docker-<c>c-<m>g-sustain-intervals.csv,
  host-3way-matrix.csv, sustain-direct.csv, sustain-direct-intervals.csv,
  DOCKER_3WAY_DONE (marker)
Writes:
  docker-3way-medians.csv, results-3way-medians.csv (host, if present),
  docker-tables.md, docker-chart.png, and, when the host matrix exists,
  chart.png (the old one is first kept as chart-prev.png, never overwritten).
Maintains one dated section, delimited by markers, in tables.md and REPORT.md.
Everything outside the markers is left byte-identical. Numbers come from the CSVs only.
"""
import csv
import glob
import os
import re
import shutil
import statistics
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

DATE = "2026-12-01"
BEGIN = "<!-- 3WAY-%s BEGIN -->" % DATE
END = "<!-- 3WAY-%s END -->" % DATE
ARMS = ["json", "binary-envelope", "binary-direct"]
ARM_COLOR = {"json": "#4c78a8", "binary-envelope": "#f58518", "binary-direct": "#54a24b"}
PAYLOADS = ["small", "large"]
BREAKDOWN = [("server_decode_us_per_reading", "decode"),
             ("server_reencode_us_per_reading", "re-encode"),
             ("plugin_us_per_reading", "plugin"),
             ("server_handler_us_per_reading", "handler")]


def num(s):
    try:
        return float(s)
    except (TypeError, ValueError):
        return None


def med(vals):
    vals = [v for v in vals if v is not None]
    return statistics.median(vals) if vals else None


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def cfg_key(c):
    if c == "host":
        return (99, 99)
    m = re.match(r"(\d+)c-(\d+)g", c)
    return (int(m.group(1)), int(m.group(2)))


def fmt(v, d=0):
    return "pending" if v is None else ("{:,.%df}" % d).format(v)


def pct(a, b):
    """% change of a relative to b."""
    if a is None or b is None or b == 0:
        return "n/a"
    return "%+.1f%%" % ((a / b - 1.0) * 100.0)


# ---------------------------------------------------------------- matrix
def load_matrices(d):
    rows = []  # (config, row)
    for p in sorted(glob.glob(os.path.join(d, "docker-*c-*g-matrix.csv"))):
        c = re.search(r"docker-(\d+c-\d+g)-matrix", p).group(1)
        rows += [(c, r) for r in read_csv(p)]
    host = os.path.join(d, "host-3way-matrix.csv")
    if os.path.exists(host):
        rows += [("host", r) for r in read_csv(host)]
    return rows


def medians(rows):
    cells = {}
    for c, r in rows:
        cells.setdefault((c, r["path"], r["payload"], int(r["batch"])), []).append(r)
    out = {}
    for k, rs in cells.items():
        m = {"runs": len(rs),
             "non_ok": sum(1 for r in rs if r["status"] != "OK"),
             "unverified": sum(1 for r in rs if r.get("rows_verified") != "yes"),
             "rps": med([num(r["readings_per_s"]) for r in rs]),
             "rps_min": min(num(r["readings_per_s"]) for r in rs),
             "rps_max": max(num(r["readings_per_s"]) for r in rs)}
        for col, _ in BREAKDOWN:
            m[col] = med([num(r.get(col)) for r in rs])
        out[k] = m
    return out


def write_medians(path, med_, configs):
    cols = ["config", "path", "payload", "batch", "runs", "non_ok_runs", "unverified_runs",
            "readings_per_s_median", "readings_per_s_min", "readings_per_s_max"] + \
           [c + "_median" for c, _ in BREAKDOWN]
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for k in sorted(med_, key=lambda k: (cfg_key(k[0]), k[2], k[3], ARMS.index(k[1]) if k[1] in ARMS else 9)):
            if k[0] not in configs:
                continue
            m = med_[k]
            w.writerow([k[0], k[1], k[2], k[3], m["runs"], m["non_ok"], m["unverified"],
                        m["rps"], m["rps_min"], m["rps_max"]] + [m[c] for c, _ in BREAKDOWN])


def md_table(head, body):
    out = ["| " + " | ".join(head) + " |", "|" + "|".join(["---"] * len(head)) + "|"]
    out += ["| " + " | ".join(str(x) for x in r) + " |" for r in body]
    return "\n".join(out) + "\n"


def throughput_table(med_, cfg):
    batches = sorted({k[3] for k in med_ if k[0] == cfg})
    body = []
    for pl in PAYLOADS:
        for b in batches:
            v = [med_.get((cfg, a, pl, b), {}).get("rps") for a in ARMS]
            if all(x is None for x in v):
                continue
            body.append([pl, b] + [fmt(x) for x in v] + [pct(v[2], v[0]), pct(v[2], v[1])])
    return md_table(["payload", "batch", "json r/s", "binary-envelope r/s", "binary-direct r/s",
                     "direct vs json", "direct vs envelope"], body)


def key_batch_table(med_, configs, batch):
    body = []
    for c in configs:
        for pl in PAYLOADS:
            v = [med_.get((c, a, pl, batch), {}).get("rps") for a in ARMS]
            if all(x is None for x in v):
                continue
            body.append([c, pl] + [fmt(x) for x in v] + [pct(v[2], v[0]), pct(v[2], v[1])])
    return md_table(["config", "payload", "json r/s", "binary-envelope r/s", "binary-direct r/s",
                     "direct vs json", "direct vs envelope"], body)


def breakdown_table(med_, cfg, batch):
    body = []
    for pl in PAYLOADS:
        for a in ARMS:
            m = med_.get((cfg, a, pl, batch))
            if not m:
                continue
            body.append([pl, a] + ["NA" if m[c] is None else "%.3f" % m[c] for c, _ in BREAKDOWN])
    return md_table(["payload", "arm"] + [n + " us/reading" for _, n in BREAKDOWN], body) if body else ""


def odd_cells(med_):
    notes = []
    for k in sorted(med_, key=lambda k: (cfg_key(k[0]), k[2], k[3], k[1])):
        m = med_[k]
        if m["non_ok"] or m["unverified"]:
            notes.append("%s %s %s batch %d: %d of %d runs non-OK, %d not row-verified"
                         % (k[0], k[1], k[2], k[3], m["non_ok"], m["runs"], m["unverified"]))
    return notes


def variance_cells(med_, thresh=0.15):
    notes = []
    for k in sorted(med_, key=lambda k: (cfg_key(k[0]), k[2], k[3], k[1])):
        m = med_[k]
        if m["rps"] and m["runs"] > 1 and (m["rps_max"] - m["rps_min"]) / m["rps"] > thresh:
            notes.append("%s %s %s batch %d: min %s, median %s, max %s r/s"
                         % (k[0], k[1], k[2], k[3], fmt(m["rps_min"]), fmt(m["rps"]), fmt(m["rps_max"])))
    return notes


# ---------------------------------------------------------------- cgroup
def cgroup_notes(d):
    lines = []
    summary, peaks, hostmem, events = [], [], [], []
    for p in sorted(glob.glob(os.path.join(d, "docker-*c-*g-cgroup.csv")), key=lambda p: cfg_key(re.search(r"docker-(\d+c-\d+g)", p).group(1))):
        rs = read_csv(p)
        if not rs:
            continue
        cfg = rs[0]["config"]
        memg = num(rs[0]["mem_g"])

        def delta(r, a):
            x, y = num(r[a + "_after"]), num(r[a + "_before"])
            return None if x is None or y is None else x - y
        oom = [r for r in rs if (delta(r, "mem_oom") or 0) > 0 or (delta(r, "mem_oom_kill") or 0) > 0]
        killed = [r for r in rs if r["docker_oom_killed"] == "true"]
        e137 = [r for r in rs if r["exit_code"] == "137" or r["docker_exit_code"] == "137"]
        nonok = [r for r in rs if r["status"] != "OK"]
        thr = [r for r in rs if (delta(r, "nr_throttled") or 0) > 0]
        nthr = sum(delta(r, "nr_throttled") or 0 for r in rs)
        nper = sum(delta(r, "nr_periods") or 0 for r in rs)
        usec = sum(delta(r, "throttled_usec") or 0 for r in rs)
        summary.append([cfg, len(rs), len(nonok), len(oom), len(killed), len(e137), len(thr),
                        "%d of %d" % (nthr, nper), "%.2f" % (usec / 1e6)])
        for r in oom + killed + e137:
            events.append("%s %s %s %s batch %s run %s: oom_delta=%s oom_kill_delta=%s docker_oom_killed=%s exit=%s/%s"
                          % (cfg, r["kind"], r["arm"], r["payload"], r["batch"], r["run"],
                             delta(r, "mem_oom"), delta(r, "mem_oom_kill"), r["docker_oom_killed"],
                             r["exit_code"], r["docker_exit_code"]))
        for pl in PAYLOADS:
            pk = [num(r["mem_peak_after"]) for r in rs if r["payload"] == pl and num(r["mem_peak_after"]) is not None]
            if pk:
                peaks.append([cfg, pl, "%.1f" % (max(pk) / 1048576.0), "%g GiB" % memg])
        fr = [num(r["host_free_mb"]) for r in rs if num(r["host_free_mb"]) is not None]
        av = [num(r["host_avail_mb"]) for r in rs if num(r["host_avail_mb"]) is not None]
        if fr and av:
            flag = ""
            if memg * 1024 > min(av):
                flag = "YES: min host available %.0f MB < limit %.0f MB" % (min(av), memg * 1024)
            hostmem.append([cfg, "%.0f" % min(fr), "%.0f" % min(av), flag or "no"])
    if not summary:
        return "No cgroup CSVs yet (pending).\n"
    out = md_table(["config", "runs", "non-OK", "runs with oom/oom_kill delta", "docker_oom_killed",
                    "exit 137", "runs throttled", "nr_throttled / nr_periods (summed deltas)",
                    "throttled s (summed)"], summary)
    out += "\nOOM events: " + ("none.\n" if not events else "\n\n" + "\n".join("- " + e for e in events) + "\n")
    out += "\nPeak container memory (memory.peak after run, max over runs):\n\n"
    out += md_table(["config", "payload", "max memory.peak MiB", "limit"], peaks)
    out += "\nHost memory at run start (minimum over runs of a config), MB:\n\n"
    out += md_table(["config", "min host free", "min host available", "available < container limit?"], hostmem)
    return out


# ---------------------------------------------------------------- sustain
def load_sustain(d):
    """Returns {(config, arm, payload): {"mean", "partial", "min", "max", "n"}}."""
    res = {}
    srcs = []
    for p in glob.glob(os.path.join(d, "docker-*c-*g-sustain.csv")):
        srcs.append((re.search(r"docker-(\d+c-\d+g)-", p).group(1), p, p.replace("-sustain.csv", "-sustain-intervals.csv")))
    srcs.append(("host", os.path.join(d, "sustain-direct.csv"), os.path.join(d, "sustain-direct-intervals.csv")))
    for cfg, sp, ip in srcs:
        summ = {}
        if os.path.exists(sp):
            for r in read_csv(sp):
                if r["status"] == "OK" and num(r["readings_per_s"]) is not None:
                    summ.setdefault((r["path"], r["payload"]), []).append(num(r["readings_per_s"]))
        ivs = {}
        if os.path.exists(ip):
            for r in read_csv(ip):
                ivs.setdefault((r["path"], r["payload"]), []).append(r)
        for key in set(summ) | set(ivs):
            e = {"mean": None, "partial": False, "min": None, "max": None, "n": 0}
            iv = ivs.get(key, [])
            rates = [num(r["readings_per_s"]) for r in iv if num(r["readings_per_s"]) is not None]
            if rates:
                e["min"], e["max"], e["n"] = min(rates), max(rates), len(rates)
            if key in summ:
                e["mean"] = med(summ[key])
            elif iv:
                tot = sum(num(r["readings"]) for r in iv)
                secs = sum(num(r["interval_s"]) for r in iv)
                e["mean"], e["partial"] = tot / secs, True
            res[(cfg,) + key] = e
    return res


def sustain_table(sus, configs):
    body = []
    for c in configs:
        for pl in PAYLOADS:
            es = [sus.get((c, a, pl)) for a in ARMS]
            cells = []
            for e in es:
                if not e or e["mean"] is None:
                    cells.append("pending")
                else:
                    s = fmt(e["mean"])
                    if e["partial"]:
                        s += " (partial, %d intervals)" % e["n"]
                    if e["min"] is not None:
                        s += " [%s-%s]" % (fmt(e["min"]), fmt(e["max"]))
                    cells.append(s)
            mj, me, md = [e["mean"] if e else None for e in es]
            body.append([c, pl] + cells + [pct(md, mj), pct(md, me)])
    return md_table(["config", "payload", "json mean r/s [min-max interval]",
                     "binary-envelope mean r/s [min-max]", "binary-direct mean r/s [min-max]",
                     "direct vs json", "direct vs envelope"], body)


# ---------------------------------------------------------------- charts
def docker_chart(med_, configs, out):
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.8), sharey=False)
    w = 0.26
    for ax, pl in zip(axes, PAYLOADS):
        for i, a in enumerate(ARMS):
            ys = [(med_.get((c, a, pl, 1000)) or {}).get("rps") or 0 for c in configs]
            ax.bar([x + (i - 1) * w for x in range(len(configs))], ys, w, label=a, color=ARM_COLOR[a])
        ax.set_xticks(range(len(configs)))
        ax.set_xticklabels(configs)
        ax.set_title("%s payload, batch 1000" % pl)
        ax.set_ylabel("readings/s (median of runs)")
        ax.grid(axis="y", alpha=0.3)
    axes[0].legend(title="path")
    fig.tight_layout()
    fig.savefig(out, dpi=110)
    plt.close(fig)


def host_chart(med_, out):
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
    for ax, pl in zip(axes, PAYLOADS):
        for a in ARMS:
            pts = sorted((k[3], m["rps"]) for k, m in med_.items()
                         if k[0] == "host" and k[1] == a and k[2] == pl and m["rps"])
            if pts:
                ax.plot([p[0] for p in pts], [p[1] for p in pts], "o-", label=a, color=ARM_COLOR[a])
        ax.set_xscale("log")
        ax.set_xlabel("batch (readings per append)")
        ax.set_ylabel("readings/s (median of runs)")
        ax.set_title("host, %s payload" % pl)
        ax.grid(alpha=0.3)
    axes[0].legend(title="path")
    fig.tight_layout()
    fig.savefig(out, dpi=110)
    plt.close(fig)


# ---------------------------------------------------------------- sections
def replace_section(path, section):
    block = BEGIN + "\n" + section.rstrip("\n") + "\n" + END + "\n"
    if os.path.exists(path):
        with open(path, newline="") as f:
            text = f.read()
    else:
        text = ""
    i, j = text.find(BEGIN), text.find(END)
    if i >= 0 and j > i:
        j += len(END)
        if text[j:j + 1] == "\n":
            j += 1
        new = text[:i] + block + text[j:]
    else:
        if text and not text.endswith("\n"):
            text += "\n"
        new = text + ("\n" if text else "") + block
    with open(path, "w", newline="") as f:
        f.write(new)


def main():
    d = sys.argv[1] if len(sys.argv) > 1 else "/workspace/fledge-bench"
    rows = load_matrices(d)
    med_ = medians(rows)
    dconfigs = sorted({c for c, _ in rows if c != "host"}, key=cfg_key)
    has_host = any(c == "host" for c, _ in rows)
    configs = dconfigs + (["host"] if has_host else [])
    done = os.path.exists(os.path.join(d, "DOCKER_3WAY_DONE"))

    write_medians(os.path.join(d, "docker-3way-medians.csv"), med_, set(dconfigs))
    if has_host:
        write_medians(os.path.join(d, "results-3way-medians.csv"), med_, {"host"})

    sus = load_sustain(d)
    sus_configs = sorted({k[0] for k in sus} | set(dconfigs), key=cfg_key)
    if "host" not in sus_configs:
        sus_configs.append("host")

    docker_chart(med_, configs, os.path.join(d, "docker-chart.png"))
    chart_note = ["![docker three-way, batch 1000](docker-chart.png)"]
    if has_host:
        chart, prev = os.path.join(d, "chart.png"), os.path.join(d, "chart-prev.png")
        if os.path.exists(chart) and not os.path.exists(prev):
            shutil.copy2(chart, prev)
        host_chart(med_, chart)
        chart_note.append("![host three-way vs batch](chart.png) (previous chart kept as chart-prev.png)")

    # ---- tables
    all_t = []
    all_t.append("### Throughput at batch 1000, all configs\n\n" + key_batch_table(med_, configs, 1000))
    if 10000 in {k[3] for k in med_}:
        all_t.append("### Throughput at batch 10000, all configs\n\n" + key_batch_table(med_, configs, 10000))
    for c in configs:
        t = "### Throughput, %s%s\n\n" % (c, " (no limits)" if c == "host" else "")
        all_t.append(t + throughput_table(med_, c))
    if not has_host:
        all_t.append("### Throughput, host (no limits)\n\npending (host-3way-matrix.csv not written yet)\n")
    for b in (1000, 10000):
        for c in configs:
            bt = breakdown_table(med_, c, b)
            if bt:
                all_t.append("### Per-reading breakdown, %s, batch %d (median us/reading)\n\n%s" % (c, b, bt))
    all_t.append("### Sustained (300 s, batch 1000), mean r/s and min-max 5 s interval\n\n" + sustain_table(sus, sus_configs))
    all_t.append("### OOM and CPU throttling (cgroup)\n\n" + cgroup_notes(d))
    odd = odd_cells(med_)
    var = variance_cells(med_)
    all_t.append("### Run quality\n\nCells (config/arm/payload/batch) with non-OK or unverified runs: "
                 + ("none.\n" if not odd else "\n\n" + "\n".join("- " + x for x in odd) + "\n")
                 + "\nCells where the 3-run spread (max-min) exceeds 15% of the median: "
                 + ("none.\n" if not var else "%d.\n\n" % len(var) + "\n".join("- " + x for x in var) + "\n"))
    tables_md = "\n".join(all_t)
    status = "COMPLETE (DOCKER_3WAY_DONE present)" if done else "DRAFT / partial (DOCKER_3WAY_DONE absent; sustained and host cells may be pending)"
    with open(os.path.join(d, "docker-tables.md"), "w") as f:
        f.write("# sqlitelb three-way tables (generated by report_docker.py)\n\nStatus: %s\n\n" % status + tables_md)

    # ---- tables.md section
    replace_section(os.path.join(d, "tables.md"),
                    "## %s: sqlitelb binary-direct three-way tables\n\nStatus: %s\n\n%s" % (DATE, status, tables_md.replace("### ", "#### ")))

    # ---- REPORT.md section
    rep = ["## %s: sqlitelb binary-direct, three-way, Docker resource limits" % DATE, "",
           "Method: storage ingest of the sqlitelb plugin, three arms: json, binary-envelope "
           "(binary body decoded, then re-encoded to JSON for the plugin; FLEDGE_BINARY_DIRECT=0) and "
           "binary-direct (plugin_reading_append_binary, no re-encode). Image fledge-bench3w:trixie, "
           "runtime only, host-built binaries bind-mounted; client and server in one container; "
           "`--cpus` 2|4, `--memory` 4|6|8g with `--memory-swap` equal to `--memory`; configs run "
           "sequentially. Payload small (5 datapoints) and large (100 datapoints), batch 1/10/100/1000/10000, "
           "3 runs per cell, medians. Sustained runs: 300 s, batch 1000. Host reference: same without limits.", "",
           "Status: %s" % status, "",
           "### Batch 1000, median readings/s", "", key_batch_table(med_, configs, 1000)]
    if not has_host:
        rep += ["Host reference matrix: pending.", ""]
    rep += ["### Sustained, mean readings/s [min-max 5 s interval]", "", sustain_table(sus, sus_configs),
            "### OOM and CPU throttling", "", cgroup_notes(d),
            "### Run quality", "",
            "Cells with non-OK or unverified runs: %s. Cells with 3-run spread above 15%% of the median: %d (see docker-tables.md)." %
            ("none" if not odd else str(len(odd)), len(var)), "",
            "Full tables: docker-tables.md; medians: docker-3way-medians.csv" + ("; results-3way-medians.csv" if has_host else "") + ".", "",
            "Charts:", ""] + ["- " + c for c in chart_note] + [""]
    # Hand written analysis, kept across re-runs: 3way-conclusion.md in the data dir
    concl = os.path.join(d, "3way-conclusion.md")
    if os.path.exists(concl):
        with open(concl) as f:
            rep += [f.read().rstrip("\n")]
    else:
        rep += ["CONCLUSION: (Lead fills in, in 3way-conclusion.md)"]
    replace_section(os.path.join(d, "REPORT.md"), "\n".join(rep))
    print("ok: %d configs, host=%s, done=%s" % (len(dconfigs), has_host, done))


if __name__ == "__main__":
    main()
