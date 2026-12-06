#!/usr/bin/env bash
# Спільні функції для прогонів E3–E5 (bash; перевірено на macOS + colima).
# Компоненти запускаються зі зібраних Release-збірок окремими процесами, щоб їх можна було
# вбити посеред прогону. Усі CSV і логи пишуться в results/.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS="$ROOT/results"
LOGS="$RESULTS/logs"
BIN="bin/Release/net10.0"
mkdir -p "$RESULTS" "$LOGS"
cd "$ROOT"

# Сплеск як в E1, плюс 100 поїздів, що не були в тунелі: по них видно свіжість стану.
# 100 тунельних поїздів (T-0001..T-0100) з 2 год накопичених даних = 720 000 показань.
BURST=(--trains 200 --tunnel-trains 100 --backlog 7200 --tunnel-for 10 --duration 180 --drain-timeout 300)
TUNNEL_TRAINS=100

build() {
    dotnet build src/TrainTelemetry.slnx -c Release -v q -nologo | grep -E "error|Build succeeded" || true
}

app_dir() { echo "$ROOT/src/Telemetry.$1/$BIN"; }

# коли стартував процес (для вирівнювання CSV з відліком від старту процесу)
started() { [ -n "${RUN:-}" ] && echo "$1,$(date +%s)" >>"$RESULTS/${RUN}_starts.csv" || true; }

# start_ingest <run> [suffix]  (--urls 0.0.0.0, щоб Prometheus з docker бачив /metrics)
start_ingest() {
    local dir; dir="$(app_dir Ingest)"
    started "ingest${2:-}"
    dotnet "$dir/Telemetry.Ingest.dll" --contentRoot "$dir" --urls http://0.0.0.0:5100 \
        --Ingest:StatsFile "$RESULTS/$1_ingest${2:-}.csv" >>"$LOGS/$1_ingest.log" 2>&1 &
    INGEST_PID=$!
    wait_http http://localhost:5100/health
}

# start_writer <run> [suffix] [extra args...]
start_writer() {
    local run=$1 suffix=${2:-}; shift; [ $# -gt 0 ] && shift
    local dir; dir="$(app_dir Writer)"
    started "writer${suffix}"
    dotnet "$dir/Telemetry.Writer.dll" --contentRoot "$dir" --urls http://0.0.0.0:5300 \
        --Writer:StatsFile "$RESULTS/${run}_writer${suffix}.csv" "$@" >>"$LOGS/${run}_writer.log" 2>&1 &
    WRITER_PID=$!
    wait_http http://localhost:5300/health
}

start_probe() {
    local dir; dir="$(app_dir Verifier)"
    started probe
    dotnet "$dir/Telemetry.Verifier.dll" probe --run "$1" --skip "$TUNNEL_TRAINS" --out "$RESULTS" \
        >>"$LOGS/$1_probe.log" 2>&1 &
    PROBE_PID=$!
}

# CPU і пам'ять контейнерів (docker stats, приблизно раз на 2 с)
start_docker_stats() {
    local out="$RESULTS/$1_docker.csv"
    echo "epoch_s,container,cpu_pct,mem" >"$out"
    (
        while true; do
            docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null |
                sed "s/^/$(date +%s),/; s/%//" >>"$out" || true
        done
    ) &
    STATS_PID=$!
}

run_emulator() {
    local run=$1; shift
    local dir; dir="$(app_dir Emulator)"
    dotnet "$dir/Telemetry.Emulator.dll" --run "$run" --out "$RESULTS" "$@" >"$LOGS/${run}_emulator.log" 2>&1 &
    EMULATOR_PID=$!
}

verify() {
    local run=$1; shift
    local dir; dir="$(app_dir Verifier)"
    dotnet "$dir/Telemetry.Verifier.dll" verify --expected "$RESULTS/${run}_expected.csv" "$@" |
        tee "$LOGS/${run}_verify.log"
}

wait_http() {
    for _ in $(seq 1 120); do
        curl -sf "$1" >/dev/null 2>&1 && return 0
        sleep 0.5
    done
    echo "timeout waiting for $1" >&2
    return 1
}

stop_pid() {
    local pid=${1:-} signal=${2:-TERM}
    [ -n "$pid" ] || return 0
    kill "-$signal" "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

# Очищає дані між прогонами без перестворення контейнерів.
reset_data() {
    for c in tt-clickhouse1 tt-clickhouse2; do
        docker exec "$c" clickhouse-client -u telemetry --password telemetry -q "TRUNCATE TABLE telemetry.telemetry_local"
    done
    docker exec tt-postgres psql -q -U telemetry -c "TRUNCATE train_state"
    for q in telemetry.live telemetry.backfill; do
        docker exec tt-rabbitmq rabbitmqctl -q purge_queue "$q" >/dev/null 2>&1 || true
    done
}

# HOLD_MERGES=1: зупинити фонові merge на час прогону, щоб верифікатор побачив дублі до склеювання
merges() {  # merges STOP|START [container...]
    local action=$1; shift
    for c in "${@:-tt-clickhouse1 tt-clickhouse2}"; do
        for node in $c; do
            docker exec "$node" clickhouse-client -u telemetry --password telemetry \
                -q "SYSTEM $action MERGES telemetry.telemetry_local"
        done
    done
}

# Події прогону (секунди від старту емулятора) -> results/<run>_events.csv
event() {
    local now; now=$(date +%s)
    echo "$((now - RUN_START)),$now,$1" >>"$RESULTS/${RUN}_events.csv"
    echo "$(date +%H:%M:%S) [$((now - RUN_START))s] $1"
}

# чекати до N-ї секунди від старту емулятора
at() {
    local left=$((RUN_START + $1 - $(date +%s)))
    if [ "$left" -gt 0 ]; then sleep "$left"; fi
}

# begin_run <run> [writer args...]: чисті дані, ingest, writer, probe, docker stats, емулятор
begin_run() {
    RUN=$1; shift
    rm -f "$RESULTS/${RUN}"_* "$LOGS/${RUN}"_*
    echo "process,epoch_s" >"$RESULTS/${RUN}_starts.csv"
    reset_data
    if [ "${HOLD_MERGES:-0}" = 1 ]; then merges STOP; fi
    start_ingest "$RUN"
    start_writer "$RUN" "" "$@"
    start_probe "$RUN"
    start_docker_stats "$RUN"
    RUN_START=$(date +%s)
    echo "elapsed_s,epoch_s,event" >"$RESULTS/${RUN}_events.csv"
    run_emulator "$RUN" "${BURST[@]}"
    event "emulator started: ${BURST[*]}"
}

ch_csv() {
    docker exec tt-clickhouse1 clickhouse-client -u telemetry --password telemetry \
        -q "$1 FORMAT CSVWithNames" >"$RESULTS/${RUN}_$2.csv"
}

# Зрізи з ClickHouse, поки дані прогону ще не стерті наступним reset_data.
# live/backfill розрізняються як в ingest: показання старше 30 с на момент приймання = backfill.
snapshot_clickhouse() {
    local kind="if(dateDiff('millisecond', ts, received_at) <= 30000, 'live', 'backfill')"
    local grp="if(train_id <= 'T-$(printf %04d "$TUNNEL_TRAINS")', 'tunnel', 'other')"
    ch_csv "SELECT $grp AS trains, $kind AS kind, count() AS rows,
                   quantiles(0.5, 0.95, 0.99)(dateDiff('millisecond', ts, written_at)) AS sensor_to_write_ms,
                   max(dateDiff('millisecond', ts, written_at)) AS sensor_to_write_max_ms,
                   quantiles(0.5, 0.95, 0.99)(dateDiff('millisecond', received_at, written_at)) AS queue_ms,
                   max(dateDiff('millisecond', received_at, written_at)) AS queue_max_ms
            FROM telemetry.telemetry_raw GROUP BY trains, kind ORDER BY trains, kind" latency
    ch_csv "SELECT toUnixTimestamp(toStartOfSecond(written_at)) AS epoch_s, $grp AS trains, $kind AS kind,
                   count() AS rows,
                   quantile(0.5)(dateDiff('millisecond', ts, written_at)) AS p50_ms,
                   quantile(0.99)(dateDiff('millisecond', ts, written_at)) AS p99_ms,
                   max(dateDiff('millisecond', ts, written_at)) AS max_ms
            FROM telemetry.telemetry_raw GROUP BY epoch_s, trains, kind ORDER BY epoch_s, trains, kind" per_second
}

# Скріншот дашборда Grafana за час прогону (headless Chrome, якщо він є)
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
grafana_shot() {  # grafana_shot <uid> <name> <from epoch s> <to epoch s> [width] [height] [extra query]
    [ -x "$CHROME" ] || return 0
    local out="$RESULTS/${RUN}_$2.png"
    for _ in 1 2 3; do
        "$CHROME" --headless=new --disable-gpu --hide-scrollbars --no-first-run \
            --user-data-dir="${TMPDIR:-/tmp}/tt-chrome" --window-size="${5:-1600},${6:-1000}" \
            --virtual-time-budget=30000 --screenshot="$out" \
            "http://localhost:3000/d/$1?orgId=1&kiosk&theme=light&from=$(($3 * 1000))&to=$(($4 * 1000))${7:-}" \
            >/dev/null 2>&1 || true
        # порожній кадр (панелі не встигли відмалюватись) важить ~20 КБ
        [ "$(wc -c <"$out" 2>/dev/null || echo 0)" -gt 50000 ] && return 0
    done
}

# end_run [verifier args...]: дочекатися емулятора, перевірити сховище, зупинити все
end_run() {
    wait "$EMULATOR_PID" || true
    event "emulator finished"
    stop_pid "$PROBE_PID"
    stop_pid "$STATS_PID"
    verify "$RUN" --wait 600 "$@"
    merges START
    event "verified"
    snapshot_clickhouse
    grafana_shot load grafana_load $((RUN_START - 5)) "$(date +%s)"
    stop_pid "$WRITER_PID"
    stop_pid "$INGEST_PID"
}

# end_run_no_verify: як end_run, але без верифікатора (для прогонів, де backlog свідомо не встигає розвантажитись)
end_run_no_verify() {
    wait "$EMULATOR_PID" || true
    event "emulator finished"
    stop_pid "$PROBE_PID"
    stop_pid "$STATS_PID"
    snapshot_clickhouse
    grafana_shot load grafana_load $((RUN_START - 5)) "$(date +%s)"
    stop_pid "$WRITER_PID"
    stop_pid "$INGEST_PID"
}
