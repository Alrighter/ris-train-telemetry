#!/usr/bin/env python3
"""Зведення прогонів E3–E5 з CSV у results/ (лише стандартна бібліотека).

    python3 scripts/summary.py e3_priority e3_shared

Друкує ключові метрики і зберігає їх у results/<run>_summary.json.
Час t усюди в секундах від старту емулятора; сплеск починається на t = 10 (вихід з тунелю).
"""
import csv
import json
import os
import sys

RESULTS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results")
RECONNECT_S = 10
PRODUCTION_END_S = 180
CAUGHT_UP = 1000  # «система наздогнала»: у чергах і буферах поїздів менше стількох показань


def read(name):
    path = os.path.join(RESULTS, name)
    if not os.path.exists(path):
        return []
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def pct(values, q):
    v = sorted(values)
    if not v:
        return None
    return v[min(len(v) - 1, max(0, round(q * (len(v) - 1))))]


def first(rows, cond):
    return next((r for r in rows if cond(r)), None)


def summarize(run):
    events = read(f"{run}_events.csv")
    if not events:
        raise SystemExit(f"{run}: no events file")
    t0 = int(events[0]["epoch_s"])
    starts = {r["process"]: int(r["epoch_s"]) for r in read(f"{run}_starts.csv")}
    s = {"run": run, "events": [[int(e["elapsed_s"]), e["event"]] for e in events]}

    def at_event(text):
        e = next((e for e in events if text in e["event"]), None)
        return int(e["elapsed_s"]) if e else None

    # --- емулятор
    emu = read(f"{run}_emulator.csv")
    for r in emu:
        r["t"] = int(r["elapsed_s"])
    last = emu[-1]
    expected = read(f"{run}_expected.csv")
    # фінальні числа емулятора з <run>_expected.csv; щосекундний CSV може не встигнути записати останню секунду
    s["generated"] = sum(int(r["generated"]) for r in expected) if expected else int(last["generated"])
    s["delivered_202"] = int(last["sent"])
    s["left_in_buffers"] = int(last["buffered"])
    s["responses_429"] = int(last["rejected_429"])
    s["failed_requests"] = int(last["failed"])
    s["peak_buffered"] = max(int(r["buffered"]) for r in emu)
    s["max_avg_response_ms"] = max(float(r["avg_latency_ms"]) for r in emu)
    rates = [int(b["sent"]) - int(a["sent"]) for a, b in zip(emu, emu[1:])]
    s["max_delivery_rate"] = max(rates)
    drained = first(emu, lambda r: r["t"] > RECONNECT_S and int(r["buffered"]) < CAUGHT_UP)
    s["backlog_drained_at_s"] = drained["t"] if drained else None

    # --- ingest (після рестарту в E4 є другий файл _2)
    ingest = []
    for suffix in ("", "_2"):
        part = read(f"{run}_ingest{suffix}.csv")
        base = starts.get(f"ingest{suffix}", t0) - t0
        for r in part:
            r["t"] = base + int(r["elapsed_s"])
        if part:
            ingest.append(part)
    s["ingest_accepted_live"] = sum(int(p[-1]["accepted_live"]) for p in ingest)
    s["ingest_accepted_backfill"] = sum(int(p[-1]["accepted_backfill"]) for p in ingest)
    s["ingest_duplicates"] = sum(int(p[-1]["duplicates"]) for p in ingest)
    s["ingest_429"] = sum(int(p[-1]["rejected_429"]) for p in ingest)
    flat_ingest = [r for p in ingest for r in p]
    s["max_live_depth"] = max(int(r["live_depth"]) for r in flat_ingest)
    s["max_backfill_depth"] = max(int(r["backfill_depth"]) for r in flat_ingest)

    # --- writer (після рестарту в E5 є другий файл _2)
    writer = []
    for suffix in ("", "_2"):
        part = read(f"{run}_writer{suffix}.csv")
        for r in part:
            r["t"] = int(r["epoch_ms"]) / 1000 - t0 if "epoch_ms" in r else \
                starts.get(f"writer{suffix}", t0) - t0 + int(r["elapsed_s"])
        if part:
            writer.append(part)
    s["written_live"] = sum(int(p[-1]["written_live"]) for p in writer)
    s["written_backfill"] = sum(int(p[-1]["written_backfill"]) for p in writer)
    s["failed_batches"] = sum(int(p[-1]["failed_batches"]) for p in writer)
    s["redelivered"] = sum(int(p[-1]["redelivered"]) for p in writer)
    s["backfill_paused_s"] = round(sum(int(p[-1]["backfill_paused_ms"]) for p in writer) / 1000, 1)
    s["max_batch_ms"] = max(int(r["last_batch_ms"]) for p in writer for r in p)
    s["max_write_rate"] = max(
        (int(b["written_live"]) + int(b["written_backfill"]) - int(a["written_live"]) - int(a["written_backfill"])
         for p in writer for a, b in zip(p, p[1:])), default=0)

    # --- вік стану на дашборді (probe читає репліку раз на секунду)
    probe = read(f"{run}_state_age.csv")
    for r in probe:
        r["t"] = int(r["epoch_ms"]) / 1000 - t0 if "epoch_ms" in r else \
            starts.get("probe", t0) - t0 + int(r["elapsed_s"])
    window = [r for r in probe if RECONNECT_S <= r["t"] <= PRODUCTION_END_S]
    burst_end = s["backlog_drained_at_s"] or PRODUCTION_END_S
    burst = [r for r in window if r["t"] <= burst_end + 5]
    steady = [r for r in window if r["t"] >= burst_end + 15]
    s["live_age_max_s"] = round(max(float(r["live_max_age_s"]) for r in window), 2)
    s["live_age_p95_s"] = round(pct([float(r["live_max_age_s"]) for r in window], 0.95), 2)
    s["live_age_burst_max_s"] = round(max(float(r["live_max_age_s"]) for r in burst), 2) if burst else None
    s["live_age_avg_burst_s"] = round(sum(float(r["live_avg_age_s"]) for r in burst) / len(burst), 2) if burst else None
    s["live_age_steady_max_s"] = round(max(float(r["live_max_age_s"]) for r in steady), 2) if steady else None
    s["live_age_avg_steady_s"] = round(sum(float(r["live_avg_age_s"]) for r in steady) / len(steady), 2) if steady else None
    tunnel_total = max(int(r["trains"]) - int(r["live_trains"]) for r in probe)
    fresh = first(window, lambda r: int(r["trains"]) - int(r["live_trains"]) == tunnel_total
                  and float(r["tunnel_max_age_s"]) < 5)
    s["tunnel_state_fresh_at_s"] = round(fresh["t"]) if fresh else None
    s["replica_lag_max_s"] = round(max(float(r["replica_lag_s"]) for r in probe), 3)

    # --- ClickHouse: затримка запису (знімок після прогону)
    for r in read(f"{run}_latency.csv"):
        k = f"{r['trains']}_{r['kind']}" if "trains" in r else r["kind"]
        s[f"{k}_rows"] = int(r["rows"])
        s[f"{k}_sensor_to_write_ms_p50_p95_p99"] = json.loads(r["sensor_to_write_ms"])
        s[f"{k}_sensor_to_write_max_ms"] = int(r["sensor_to_write_max_ms"])
        s[f"{k}_queue_ms_p50_p95_p99"] = json.loads(r["queue_ms"])
        s[f"{k}_queue_max_ms"] = int(r["queue_max_ms"])

    # --- затримка live-показань поїздів поза тунелем по секундах: сплеск проти спокою
    per_second = [r for r in read(f"{run}_per_second.csv") if r.get("trains") == "other" and r["kind"] == "live"]
    for r in per_second:
        r["t"] = int(r["epoch_s"]) - t0
    burst_ps = [float(r["p99_ms"]) for r in per_second if RECONNECT_S <= r["t"] <= burst_end + 5]
    steady_ps = [float(r["p99_ms"]) for r in per_second if burst_end + 15 <= r["t"] <= PRODUCTION_END_S]
    if burst_ps:
        s["other_live_sensor_to_write_p99_burst_max_ms"] = round(max(burst_ps))
    if steady_ps:
        s["other_live_sensor_to_write_p99_steady_median_ms"] = round(pct(steady_ps, 0.5))

    # --- CPU контейнерів
    cpu = {}
    for r in read(f"{run}_docker.csv"):
        try:
            cpu[r["container"]] = max(cpu.get(r["container"], 0.0), float(r["cpu_pct"]))
        except ValueError:
            pass
    s["max_cpu_pct"] = {k.replace("tt-", ""): round(v, 1) for k, v in sorted(cpu.items())}

    # --- верифікатор
    verify = read(f"{run}_verify.csv")
    for phase in ("before_optimize", "after_optimize"):
        rows = [r for r in verify if r["phase"] == phase]
        if rows:
            s[f"verify_{phase}"] = {
                "expected": sum(int(r["last_seq"]) for r in rows),
                "rows": sum(int(r["rows"]) for r in rows),
                "unique": sum(int(r["unique"]) for r in rows),
                "lost": sum(int(r["lost"]) for r in rows),
                "duplicates": sum(int(r["duplicates"]) for r in rows),
                "extra": sum(int(r["extra"]) for r in rows),
            }

    # --- відмова і відновлення (E4, E5)
    down = at_event("killed") or at_event("docker stop") or at_event("ingest stop")
    up = at_event("started again") or at_event("clickhouse2 started")
    if down is not None and up is not None:
        s["outage_from_s"], s["outage_to_s"] = down, up
        outage = [r for r in window if down <= r["t"] <= up + 30]
        if outage:
            s["live_age_max_during_outage_s"] = round(max(float(r["live_max_age_s"]) for r in outage), 2)
        s["max_queue_during_outage"] = max(
            (int(r["live_depth"]) + int(r["backfill_depth"]) for r in flat_ingest if down <= r["t"] <= up + 5),
            default=None)
        failed = [r for p in writer for r in p]
        fails = [(r["t"], int(r["failed_batches"])) for r in failed]
        last_fail = None
        for (ta, fa), (tb, fb) in zip(fails, fails[1:]):
            if fb > fa:
                last_fail = tb
        s["last_failed_batch_at_s"] = round(last_fail) if last_fail else None

        def emu_buffered(t):
            best = min(emu, key=lambda r: abs(r["t"] - t))
            return int(best["buffered"])

        caught = first(sorted(flat_ingest, key=lambda r: r["t"]),
                       lambda r: r["t"] >= up and int(r["live_depth"]) + int(r["backfill_depth"]) < CAUGHT_UP
                       and emu_buffered(r["t"]) < CAUGHT_UP)
        s["caught_up_at_s"] = round(caught["t"]) if caught else None
        s["recovery_s"] = round(caught["t"] - up) if caught else None

    with open(os.path.join(RESULTS, f"{run}_summary.json"), "w") as f:
        json.dump(s, f, ensure_ascii=False, indent=2)
    return s


def main():
    runs = sys.argv[1:]
    if not runs:
        print(__doc__)
        return 1
    for run in runs:
        s = summarize(run)
        print(f"\n== {run}")
        for k, v in s.items():
            if k != "run":
                print(f"{k:38} : {v}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
