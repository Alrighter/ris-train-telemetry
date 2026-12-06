#!/usr/bin/env python3
"""Графіки для звіту з CSV у results/ (потрібен matplotlib).

    python3 scripts/plots.py e3 e4 e5

Пише results/fig_<name>.png. Час по осі X у секундах від старту емулятора.
"""
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from summary import RESULTS, read  # noqa: E402

plt.rcParams.update({
    "font.size": 10, "axes.grid": True, "grid.color": "#dddddd", "axes.spines.top": False,
    "axes.spines.right": False, "figure.dpi": 150, "savefig.bbox": "tight",
})


def t0(run):
    return int(read(f"{run}_events.csv")[0]["epoch_s"])


def starts(run):
    return {r["process"]: int(r["epoch_s"]) for r in read(f"{run}_starts.csv")}


def series(run, name, suffixes=("",), proc=None):
    """Рядки CSV з полем t (секунди від старту емулятора)."""
    base, st, out = t0(run), starts(run), []
    for suffix in suffixes:
        for r in read(f"{run}_{name}{suffix}.csv"):
            if "epoch_ms" in r:
                r["t"] = int(r["epoch_ms"]) / 1000 - base
            elif name == "emulator":
                r["t"] = int(r["elapsed_s"])
            else:
                r["t"] = st.get(f"{proc or name}{suffix}", base) - base + int(r["elapsed_s"])
            out.append(r)
    return out


def events(run):
    return [(int(e["elapsed_s"]), e["event"]) for e in read(f"{run}_events.csv")][1:-2]


def mark(ax, run, labels, text=True):
    for t, name in events(run):
        label = next((v for k, v in labels.items() if k in name), None)
        if label:
            ax.axvline(t, color="black", linestyle=":", linewidth=1)
            if text:
                ax.annotate(label, (t, 1), xycoords=("data", "axes fraction"), xytext=(3, 4),
                            textcoords="offset points", fontsize=8)


def save(fig, name):
    path = os.path.join(RESULTS, f"fig_{name}.png")
    fig.savefig(path)
    plt.close(fig)
    print(path)


def e3():
    fig, axes = plt.subplots(2, 1, figsize=(8, 6), sharex=True)
    panels = [("e3", "Пакетний writer (5000 показань / 500 мс)"),
              ("e3_slow", "Повільний writer (INSERT на кожне показання, як заглушка)")]
    for ax, (prefix, title) in zip(axes, panels):
        for mode, label, color, ls in (("priority", "з пріоритетом live", "black", "-"),
                                       ("shared", "без пріоритету", "#777777", "--")):
            run = f"{prefix}_{mode}"
            if not read(f"{run}_events.csv"):
                continue
            probe = [r for r in series(run, "state_age", proc="probe") if 0 <= r["t"] <= 182]
            ax.plot([r["t"] for r in probe], [float(r["live_max_age_s"]) for r in probe],
                    color=color, ls=ls, label=label)
        ax.set_title(title, fontsize=10)
        ax.set_ylabel("макс. вік стану, с")
        ax.axvline(10, color="black", linestyle=":", linewidth=1)
        ax.legend(loc="upper right", fontsize=8)
    axes[-1].set_xlabel("секунди від старту (100 поїздів виходять з тунелю на 10-й)")
    fig.suptitle("Поїзди поза тунелем: now() − last_ts у репліці PostgreSQL", fontsize=10)
    save(fig, "e3")


def outage(run, name, title, labels):
    fig, (a, b, c) = plt.subplots(3, 1, figsize=(8, 7), sharex=True)
    ingest = series(run, "ingest", ("", "_2"))
    a.plot([r["t"] for r in ingest], [int(r["backfill_depth"]) / 1000 for r in ingest], color="black", label="backfill")
    a.plot([r["t"] for r in ingest], [int(r["live_depth"]) / 1000 for r in ingest], color="#888888", ls="--", label="live")
    a.set_ylabel("у черзі (ready), тис.")
    a.legend(loc="upper right", fontsize=8)
    a.set_title(title, fontsize=10, pad=16)

    writer = series(run, "writer", ("", "_2"))
    pts = []
    for p, q in zip(writer, writer[1:]):
        if q["t"] - p["t"] >= 3 or q["t"] <= p["t"]:
            pts.append((p["t"] + 1, float("nan")))  # writer не працював: розрив лінії
            continue
        d = int(q["written_live"]) + int(q["written_backfill"]) - int(p["written_live"]) - int(p["written_backfill"])
        pts.append((q["t"], max(d, 0) / (q["t"] - p["t"]) / 1000))
    b.plot([t for t, _ in pts], [v for _, v in pts], color="black", lw=0.8)
    b.set_ylabel("writer, тис. рядків/с")

    probe = series(run, "state_age", proc="probe")
    c.plot([r["t"] for r in probe], [float(r["live_max_age_s"]) for r in probe], color="black")
    c.set_ylabel("макс. вік стану, с")
    c.set_xlabel("секунди від старту (вихід з тунелю на 10-й)")
    for ax in (a, b, c):
        mark(ax, run, labels, text=ax is a)
    a.set_xlim(0, max(r["t"] for r in ingest) + 2)
    save(fig, name)


def e4():
    for run in ("e4_term", "e4_kill"):
        if read(f"{run}_events.csv"):
            outage(run, run, f"{run}: рестарт ingest посеред вивантаження backlog",
                   {"ingest stop": "ingest стоп", "started again": "ingest старт"})


def e5():
    outage("e5_writer", "e5_writer", "Writer вбито (SIGKILL) і запущено знову через 45 с",
           {"killed": "writer вбито", "started again": "writer запущено"})
    outage("e5_shard", "e5_shard", "docker stop clickhouse2 на 30 с",
           {"docker stop": "шард зупинено", "clickhouse2 started": "шард запущено"})


if __name__ == "__main__":
    for name in sys.argv[1:] or ["e3", "e4", "e5"]:
        globals()[name]()
