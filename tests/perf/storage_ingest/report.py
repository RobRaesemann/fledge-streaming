#!/usr/bin/env python3
"""
Build the storage ingest benchmark report from the harness CSV files.

    report.py --dir /workspace/fledge-bench [--charts]

Reads (whichever exist) in --dir:
    baseline-json.csv          JSON path before any product change (official baseline)
    baseline-stream-ref.csv    old TCP stream path, reference only
    post-binary.csv            binary path after the change
    post-json-control.csv      JSON path after the change, same build/time window as binary
    sustain-*.csv              5 minute runs (one row per run)
    sustain-*-intervals.csv    per interval throughput of those runs

Writes results.csv (all rows), results-medians.csv, tables.md (markdown
tables, pasted into RESULTS.md) and, with --charts (needs matplotlib),
throughput.png, breakdown-batch1000.png, breakdown-batch100.png,
sustain.png.
"""
import argparse
import csv
import glob
import os
import statistics
from collections import OrderedDict, defaultdict

SERIES = OrderedDict([
    ("baseline/json", "JSON (baseline, before change)"),
    ("post/json", "JSON (after change, control)"),
    ("post/binary", "binary (after change)"),
    ("baseline/stream_ref", "old stream (reference)"),
])

NUMERIC = ["readings_per_s", "p50_ms", "p99_ms", "max_ms", "client_cpu_us_per_reading",
           "server_cpu_us_per_reading", "body_bytes_per_reading", "wire_bytes_per_reading",
           "encode_us_per_reading", "server_handler_us_per_reading", "server_decode_us_per_reading",
           "server_reencode_us_per_reading", "plugin_us_per_reading", "json_parse_us_per_reading"]


def num(v):
    try:
        f = float(v)
        return f
    except (TypeError, ValueError):
        return None


def load(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def cell_key(r):
    return (r["phase"] + "/" + r["path"], r["plugin"], r["payload"], int(r["batch"]))


def summarize(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[cell_key(r)].append(r)
    out = OrderedDict()
    for key in sorted(groups, key=lambda k: (list(SERIES).index(k[0]) if k[0] in SERIES else 99,
                                              k[1], k[2], k[3])):
        rs = groups[key]
        ok = [r for r in rs if r["status"] == "OK"]
        m = {"runs": len(rs), "ok": len(ok),
             "statuses": ",".join(sorted(set(r["status"] for r in rs))),
             "rows_verified": all(r.get("rows_verified") == "yes" for r in ok) if ok else False,
             "content_type": ",".join(sorted(set(r.get("content_type", "") for r in ok)))}
        for c in NUMERIC:
            m[c] = median([num(r.get(c)) for r in ok])
        out[key] = m
    return out


def fmt(v, digits=1):
    if v is None:
        return "–"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.{digits}f}"


def tables(med):
    lines = []
    plugins = sorted({k[1] for k in med}, key=lambda p: ["sqlitelb", "sqlite"].index(p) if p in ("sqlitelb", "sqlite") else 9)
    for plugin in plugins:
        for payload in ("small", "large"):
            batches = sorted({k[3] for k in med if k[1] == plugin and k[2] == payload})
            if not batches:
                continue
            lines.append(f"#### {plugin}, {payload} payload: readings/s (median), p50 / p99 append latency ms")
            lines.append("")
            hdr = "| batch | " + " | ".join(SERIES[s] for s in SERIES if any((s, plugin, payload, b) in med for b in batches)) + " | binary vs JSON (after) |"
            present = [s for s in SERIES if any((s, plugin, payload, b) in med for b in batches)]
            lines.append(hdr)
            lines.append("|---:|" + "---:|" * len(present) + "---:|")
            for b in batches:
                cells = []
                for s in present:
                    m = med.get((s, plugin, payload, b))
                    if not m:
                        cells.append("–")
                    elif m["ok"] == 0:
                        cells.append(f"{m['statuses']} ({m['runs']}/{m['runs']})")
                    else:
                        note = "" if m["ok"] == m["runs"] else f" ({m['ok']}/{m['runs']} OK)"
                        cells.append(f"{fmt(m['readings_per_s'], 0)} ({fmt(m['p50_ms'], 2)} / {fmt(m['p99_ms'], 2)}){note}")
                jb = med.get(("post/json", plugin, payload, b))
                bb = med.get(("post/binary", plugin, payload, b))
                if jb and bb and jb["readings_per_s"] and bb["readings_per_s"]:
                    ratio = f"{(bb['readings_per_s'] / jb['readings_per_s'] - 1) * 100:+.0f}%"
                else:
                    ratio = "–"
                lines.append(f"| {b} | " + " | ".join(cells) + f" | {ratio} |")
            lines.append("")
    # Where the time goes
    lines.append("#### Where the time goes (µs per reading, medians; batch 1000)")
    lines.append("")
    lines.append("| plugin | payload | path | wall | client encode | HTTP + wire + client other | server decode | server re-encode | plugin (parse + insert) | of which JSON parse (offline est.) | server other | server CPU | client CPU | body B/reading |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for plugin in plugins:
        for payload in ("small", "large"):
            for s in ("baseline/json", "post/json", "post/binary"):
                m = med.get((s, plugin, payload, 1000))
                if not m or not m["readings_per_s"]:
                    continue
                parts = breakdown(m)
                lines.append(f"| {plugin} | {payload} | {SERIES[s]} | {fmt(parts['wall'], 1)} | {fmt(parts['encode'], 1)} | "
                             f"{fmt(parts['http'], 1)} | {fmt(parts['decode'], 1)} | {fmt(parts['reencode'], 1)} | "
                             f"{fmt(m['plugin_us_per_reading'], 1)} | {fmt(m['json_parse_us_per_reading'], 1)} | "
                             f"{fmt(parts['server_other'], 1)} | {fmt(m['server_cpu_us_per_reading'], 1)} | "
                             f"{fmt(m['client_cpu_us_per_reading'], 1)} | {fmt(m['body_bytes_per_reading'], 0)} |")
    lines.append("")
    return "\n".join(lines)


def breakdown(m):
    """Split the closed loop wall time per reading into parts (µs)."""
    wall = 1e6 / m["readings_per_s"]
    enc = m["encode_us_per_reading"] or 0.0
    dec = m["server_decode_us_per_reading"] or 0.0
    reenc = m["server_reencode_us_per_reading"] or 0.0
    plugin = m["plugin_us_per_reading"] or 0.0
    parse = min(m["json_parse_us_per_reading"] or 0.0, plugin)
    handler = m["server_handler_us_per_reading"] or 0.0
    server_other = max(handler - dec - reenc - plugin, 0.0)
    http = max(wall - enc - handler, 0.0)
    return {"wall": wall, "encode": enc, "decode": dec, "reencode": reenc, "parse": parse,
            "insert": plugin - parse, "server_other": server_other, "http": http}


def write_results_csv(path, rows):
    if not rows:
        return
    cols = []
    for r in rows:
        for c in r:
            if c not in cols:
                cols.append(c)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow(r)


def write_medians_csv(path, med):
    cols = ["series", "phase_path", "plugin", "payload", "batch", "runs", "ok", "statuses", "rows_verified", "content_type"] + NUMERIC
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for k, m in med.items():
            w.writerow([SERIES.get(k[0], k[0]), k[0], k[1], k[2], k[3], m["runs"], m["ok"], m["statuses"],
                        "yes" if m["rows_verified"] else "no", m["content_type"]] +
                       ["" if m[c] is None else round(m[c], 4) for c in NUMERIC])


# ----------------------------------------------------------------- charts

LIGHT = {"surface": "#ffffff", "text": "#191919", "text2": "#666666", "grid": "#e6e6e6"}
COLORS = {"baseline/json": "#257de0", "post/json": "#00b894", "post/binary": "#f47230",
          "baseline/stream_ref": "#6a4ce2"}
STYLES = {"baseline/json": "-", "post/json": "--", "post/binary": "-", "baseline/stream_ref": ":"}
PARTS = [("encode", "client encode", "#257de0"), ("http", "HTTP + wire + client other", "#f47230"),
         ("decode", "server binary decode", "#00b894"), ("reencode", "server JSON re-encode", "#f2a600"),
         ("parse", "plugin JSON parse (est.)", "#ee7fac"), ("insert", "plugin insert + rest", "#008a17"),
         ("server_other", "server other", "#6a4ce2")]


def style_axes(ax):
    ax.set_facecolor(LIGHT["surface"])
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(LIGHT["grid"])
    ax.tick_params(colors=LIGHT["text2"], labelsize=9)
    ax.grid(True, which="major", color=LIGHT["grid"], linewidth=0.8)
    ax.set_axisbelow(True)


def chart_throughput(med, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(2, 2, figsize=(12, 8.5), facecolor=LIGHT["surface"])
    for i, plugin in enumerate(("sqlitelb", "sqlite")):
        for j, payload in enumerate(("small", "large")):
            ax = axes[i][j]
            style_axes(ax)
            for s in SERIES:
                pts = sorted((k[3], m["readings_per_s"]) for k, m in med.items()
                             if k[0] == s and k[1] == plugin and k[2] == payload and m["ok"] > 0 and m["readings_per_s"])
                if not pts:
                    continue
                xs, ys = zip(*pts)
                ax.plot(xs, ys, STYLES[s], color=COLORS[s], linewidth=2, marker="o", markersize=6,
                        markeredgecolor=LIGHT["surface"], markeredgewidth=1.5, label=SERIES[s])
            ax.set_xscale("log")
            ax.set_yscale("log")
            ax.set_title(f"{plugin}, {payload} payload", color=LIGHT["text"], fontsize=11, loc="left")
            ax.set_xlabel("readings per append (batch)", color=LIGHT["text2"], fontsize=9)
            ax.set_ylabel("readings / s (median)", color=LIGHT["text2"], fontsize=9)
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.965), ncol=4, frameon=False,
               fontsize=9, labelcolor=LIGHT["text"])
    fig.suptitle("Storage ingest throughput, closed loop, one client thread", color=LIGHT["text"],
                 fontsize=13, x=0.01, ha="left", y=0.995)
    fig.tight_layout(rect=(0, 0, 1, 0.92))
    fig.savefig(out, dpi=130)
    plt.close(fig)


def chart_breakdown(med, batch, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(1, 4, figsize=(14, 5.2), facecolor=LIGHT["surface"])
    col = 0
    for plugin in ("sqlitelb", "sqlite"):
        for payload in ("small", "large"):
            ax = axes[col]
            col += 1
            style_axes(ax)
            ax.grid(False, axis="x")
            names, stacks = [], []
            for s, short in (("baseline/json", "JSON\nbefore"), ("post/json", "JSON\nafter"), ("post/binary", "binary\nafter")):
                m = med.get((s, plugin, payload, batch))
                if not m or not m["readings_per_s"]:
                    continue
                names.append(short)
                stacks.append(breakdown(m))
            bottoms = [0.0] * len(stacks)
            for key, label, color in PARTS:
                vals = [st[key] for st in stacks]
                ax.bar(range(len(stacks)), vals, bottom=bottoms, color=color, width=0.6,
                       edgecolor=LIGHT["surface"], linewidth=1.5, label=label)
                bottoms = [b + v for b, v in zip(bottoms, vals)]
            for x, total in enumerate(bottoms):
                ax.text(x, total, f"{total:.1f}", ha="center", va="bottom", fontsize=8, color=LIGHT["text"])
            ax.set_xticks(range(len(names)))
            ax.set_xticklabels(names, fontsize=9, color=LIGHT["text2"])
            ax.set_title(f"{plugin}, {payload}", color=LIGHT["text"], fontsize=10, loc="left")
            ax.set_ylabel("µs per reading" if col == 1 else "", color=LIGHT["text2"], fontsize=9)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.94), ncol=4, frameon=False,
               fontsize=9, labelcolor=LIGHT["text"])
    fig.suptitle(f"Where the time goes per reading, batch {batch} (closed loop wall time split)",
                 color=LIGHT["text"], fontsize=12, x=0.01, ha="left", y=0.995)
    fig.tight_layout(rect=(0, 0, 1, 0.80))
    fig.savefig(out, dpi=130)
    plt.close(fig)


def chart_sustain(directory, out):
    files = sorted(glob.glob(os.path.join(directory, "sustain-*-intervals.csv")))
    if not files:
        return False
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    series = defaultdict(list)
    for f in files:
        for r in load(f):
            key = (r.get("plugin", "?"), r.get("payload", "?"), r.get("format", r.get("path", "?")))
            t = num(r.get("t_end_s") or r.get("elapsed_s") or r.get("t_s"))
            rate = num(r.get("readings_per_s") or r.get("rate"))
            if t is not None and rate is not None:
                series[key].append((t, rate))
    panels = sorted({(k[0], k[1]) for k in series})
    if not panels:
        return False
    fig, axes = plt.subplots(1, len(panels), figsize=(6 * len(panels), 4.2), facecolor=LIGHT["surface"], squeeze=False)
    for ax, (plugin, payload) in zip(axes[0], panels):
        style_axes(ax)
        for fmt_, color in (("json", COLORS["post/json"]), ("binary", COLORS["post/binary"])):
            pts = sorted(series.get((plugin, payload, fmt_), []))
            if pts:
                xs, ys = zip(*pts)
                ax.plot(xs, ys, color=color, linewidth=2, label=fmt_)
        ax.set_ylim(bottom=0)
        ax.set_title(f"{plugin}, {payload}: 5 minute sustained run", color=LIGHT["text"], fontsize=10, loc="left")
        ax.set_xlabel("seconds", color=LIGHT["text2"], fontsize=9)
        ax.set_ylabel("readings / s per interval", color=LIGHT["text2"], fontsize=9)
        ax.legend(frameon=False, fontsize=9)
    fig.tight_layout()
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="/workspace/fledge-bench")
    ap.add_argument("--charts", action="store_true")
    a = ap.parse_args()
    d = a.dir
    rows = []
    for name in ("baseline-json.csv", "baseline-stream-ref.csv", "post-binary.csv", "post-json-control.csv"):
        rows += load(os.path.join(d, name))
    write_results_csv(os.path.join(d, "results.csv"), rows)
    med = summarize(rows)
    write_medians_csv(os.path.join(d, "results-medians.csv"), med)
    with open(os.path.join(d, "tables.md"), "w") as f:
        f.write(tables(med))
    if a.charts:
        chart_throughput(med, os.path.join(d, "throughput.png"))
        chart_breakdown(med, 1000, os.path.join(d, "breakdown-batch1000.png"))
        chart_breakdown(med, 100, os.path.join(d, "breakdown-batch100.png"))
        chart_sustain(d, os.path.join(d, "sustain.png"))
    print(f"{len(rows)} rows, {len(med)} cells -> {d}/results.csv, results-medians.csv, tables.md")


if __name__ == "__main__":
    main()
